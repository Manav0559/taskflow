// Package worker implements the lease/execute/complete loop that turns pending
// job_runs into finished (or retried, or dead-lettered) ones, plus the
// heartbeat and lease-reclaim background loops that keep the fleet healthy.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/manavsingla/taskflow/internal/metrics"
	"github.com/manavsingla/taskflow/internal/model"
	"github.com/manavsingla/taskflow/internal/store"
)

var tracer = otel.Tracer("taskflow/worker")

const maxBackoff = 5 * time.Minute

// leaseRenewDivisor sets how often a running handler's lease is extended: every
// LeaseDuration/3, so two consecutive renewals can fail (a DB blip) before the
// lease actually lapses.
const leaseRenewDivisor = 3

type Pool struct {
	Store         store.Store
	WorkerID      string
	Concurrency   int
	LeaseDuration time.Duration
	PollInterval  time.Duration
	Logger        *slog.Logger

	handlers map[string]Handler
	mu       sync.RWMutex
}

func NewPool(st store.Store, workerID string, concurrency int, leaseDuration, pollInterval time.Duration, log *slog.Logger) *Pool {
	return &Pool{
		Store:         st,
		WorkerID:      workerID,
		Concurrency:   concurrency,
		LeaseDuration: leaseDuration,
		PollInterval:  pollInterval,
		Logger:        log,
		handlers:      make(map[string]Handler),
	}
}

// RegisterHandler binds h to jobName; executeOne looks handlers up by model.Job.Name.
func (p *Pool) RegisterHandler(jobName string, h Handler) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.handlers[jobName] = h
}

// Run blocks until ctx is cancelled, running Concurrency lease/execute loops
// plus one heartbeat loop and one janitor (lease-reclaim) loop.
func (p *Pool) Run(ctx context.Context) error {
	var wg sync.WaitGroup

	for i := 0; i < p.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.leaseLoop(ctx)
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		p.heartbeatLoop(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		p.janitorLoop(ctx)
	}()

	<-ctx.Done()
	wg.Wait()
	return ctx.Err()
}

// leaseLoop is the body run by each of the Concurrency worker goroutines.
func (p *Pool) leaseLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}

		run, job, err := p.Store.LeaseNextRun(ctx, p.WorkerID, p.LeaseDuration)
		if err != nil {
			p.Logger.Error("lease next run failed", "error", err)
			if !sleepCtx(ctx, p.PollInterval) {
				return
			}
			continue
		}
		if run == nil {
			if !sleepCtx(ctx, p.PollInterval) {
				return
			}
			continue
		}

		p.executeOne(ctx, run, job)
	}
}

// sleepCtx sleeps for d or until ctx is done, whichever comes first, reporting
// which happened so callers can stop promptly on shutdown instead of finishing
// out a poll-interval sleep first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (p *Pool) executeOne(ctx context.Context, run *model.JobRun, job *model.Job) {
	ctx, span := tracer.Start(ctx, "worker.executeOne", trace.WithAttributes(
		attribute.String("job.id", job.ID),
		attribute.String("job.name", job.Name),
		attribute.String("run.id", run.ID),
		attribute.Int("run.attempt", int(run.Attempt)),
	))
	defer span.End()

	p.mu.RLock()
	h, ok := p.handlers[job.Name]
	p.mu.RUnlock()

	lease := store.LeaseOf(run, p.WorkerID)

	if !ok {
		msg := "no handler registered for job: " + job.Name
		if err := p.Store.FailRun(ctx, lease, msg, false, 0); err != nil {
			p.Logger.Error("fail run failed", "run_id", run.ID, "error", err)
		}
		if err := p.Store.MarkDead(ctx, lease, "no handler"); err != nil {
			p.Logger.Error("mark dead failed", "run_id", run.ID, "error", err)
		}
		metrics.RunsCompleted.WithLabelValues("dead").Inc()
		span.SetStatus(codes.Error, msg)
		p.Logger.Error("job run dead: no handler registered",
			"run_id", run.ID, "job_id", job.ID, "job_name", job.Name)
		return
	}

	runCtx, cancel := context.WithTimeout(ctx, time.Duration(job.TimeoutSeconds)*time.Second)
	defer cancel()

	// Keep the lease alive while the handler runs, so a job that takes longer than
	// LeaseDuration isn't reclaimed and executed a second time concurrently. If the
	// lease is lost anyway (e.g. this worker was partitioned from the DB for longer
	// than LeaseDuration and another worker reclaimed the run), cancel the handler:
	// the run now belongs to someone else.
	var leaseLost atomic.Bool
	stopRenew := p.startLeaseRenewal(runCtx, lease, func() {
		leaseLost.Store(true)
		cancel()
	})

	if err := p.Store.MarkRunning(ctx, lease); err != nil {
		if p.lostOnWrite(err, run, job, "mark_running") {
			stopRenew()
			return
		}
		p.Logger.Error("mark running failed", "run_id", run.ID, "error", err)
	}
	metrics.RunsLeased.WithLabelValues(p.WorkerID).Inc()

	start := time.Now()
	result, err := h(runCtx, job, run)
	metrics.RunDuration.Observe(time.Since(start).Seconds())
	stopRenew()

	if leaseLost.Load() {
		metrics.RunsCompleted.WithLabelValues("lease_lost").Inc()
		span.SetStatus(codes.Error, "lease lost")
		p.Logger.Warn("lease lost while executing; abandoning run to its new owner",
			"run_id", run.ID, "job_id", job.ID, "job_name", job.Name, "attempt", run.Attempt)
		return
	}

	// Defensive: a handler that ignores ctx and returns nil error on a timed-out
	// run should still be treated as a failure, not a success.
	if err == nil && runCtx.Err() != nil {
		err = runCtx.Err()
	}

	if err == nil {
		if cerr := p.Store.CompleteRun(ctx, lease, result); cerr != nil {
			if p.lostOnWrite(cerr, run, job, "complete") {
				return
			}
			p.Logger.Error("complete run failed", "run_id", run.ID, "error", cerr)
		}
		metrics.RunsCompleted.WithLabelValues("succeeded").Inc()
		span.SetStatus(codes.Ok, "")
		p.Logger.Info("job run succeeded", "run_id", run.ID, "job_id", job.ID, "job_name", job.Name)
		return
	}

	span.RecordError(err)

	// run.Attempt already reflects this attempt (LeaseNextRun increments it),
	// so comparing it directly to MaxAttempts tells us if another try remains.
	if run.Attempt < job.MaxAttempts {
		backoff := time.Duration(1<<uint(run.Attempt)) * time.Second
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
		if ferr := p.Store.FailRun(ctx, lease, err.Error(), true, backoff); ferr != nil {
			if p.lostOnWrite(ferr, run, job, "requeue") {
				return
			}
			p.Logger.Error("fail run failed", "run_id", run.ID, "error", ferr)
		}
		metrics.RunsCompleted.WithLabelValues("failed").Inc()
		p.Logger.Warn("job run failed, will retry",
			"run_id", run.ID, "job_id", job.ID, "job_name", job.Name,
			"attempt", run.Attempt, "max_attempts", job.MaxAttempts,
			"backoff", backoff, "error", err)
		return
	}

	if ferr := p.Store.FailRun(ctx, lease, err.Error(), false, 0); ferr != nil {
		if p.lostOnWrite(ferr, run, job, "fail") {
			return
		}
		p.Logger.Error("fail run failed", "run_id", run.ID, "error", ferr)
	}
	if derr := p.Store.MarkDead(ctx, lease, "max attempts exceeded"); derr != nil {
		p.Logger.Error("mark dead failed", "run_id", run.ID, "error", derr)
	}
	metrics.RunsCompleted.WithLabelValues("dead").Inc()
	span.SetStatus(codes.Error, err.Error())
	p.Logger.Error("job run dead: max attempts exceeded",
		"run_id", run.ID, "job_id", job.ID, "job_name", job.Name,
		"attempt", run.Attempt, "max_attempts", job.MaxAttempts, "error", err)
}

// lostOnWrite reports whether err means this worker's lease was fenced off (the run
// was reclaimed and belongs to someone else now). The write was rejected, which is
// the point: the result of this attempt is discarded rather than overwriting the
// new owner's state.
func (p *Pool) lostOnWrite(err error, run *model.JobRun, job *model.Job, op string) bool {
	if !errors.Is(err, store.ErrLeaseLost) {
		return false
	}
	metrics.RunsCompleted.WithLabelValues("lease_lost").Inc()
	p.Logger.Warn("lease lost before result could be recorded; discarding this attempt's outcome",
		"op", op, "run_id", run.ID, "job_id", job.ID, "job_name", job.Name, "attempt", run.Attempt)
	return true
}

// startLeaseRenewal extends run's lease every LeaseDuration/leaseRenewDivisor until
// the returned stop func is called. If the store reports the lease is no longer
// ours (ErrLeaseLost: reclaimed and possibly re-leased by another worker), onLost is
// called once and renewal stops. Transient errors are logged and retried on the
// next tick; if they persist past LeaseDuration the lease expires and the next
// successful round trip reports it lost.
func (p *Pool) startLeaseRenewal(ctx context.Context, lease store.Lease, onLost func()) (stop func()) {
	interval := p.LeaseDuration / leaseRenewDivisor
	if interval <= 0 {
		return func() {}
	}
	done := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				err := p.Store.ExtendLease(ctx, lease, p.LeaseDuration)
				switch {
				case err == nil:
					metrics.LeaseRenewals.Inc()
				case errors.Is(err, store.ErrLeaseLost):
					onLost()
					return
				case ctx.Err() == nil:
					p.Logger.Warn("extend lease failed; will retry", "run_id", lease.RunID, "error", err)
				}
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() { close(done) })
		<-finished
	}
}
