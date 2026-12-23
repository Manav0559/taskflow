package integration

// Failure-injection tests: these kill real worker / scheduler processes with SIGKILL
// mid-flight and assert what the system actually guarantees afterwards. They need a
// real Postgres (DATABASE_URL) and are skipped without one. See docs/FAILURE_MODES.md
// for the guarantees these tests back up and the ones the design does not make.

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/manavsingla/taskflow/internal/model"
	"github.com/manavsingla/taskflow/internal/scheduler"
	"github.com/manavsingla/taskflow/internal/store"
	"github.com/manavsingla/taskflow/internal/worker"
)

// Short timings so the tests run in seconds. The production defaults are
// LEASE_DURATION=30s and POLL_INTERVAL=1s; every bound asserted below scales with them.
const (
	fiLease = 3 * time.Second
	fiPoll  = 100 * time.Millisecond
	// The janitor runs every 5*PollInterval (internal/worker/janitor.go), and a
	// reclaimed run is picked up on the next poll, so after a lease expires a live
	// worker re-leases it within 5*poll + poll. slack absorbs scheduling noise on
	// a loaded laptop / CI runner.
	fiReclaimBound = 5*fiPoll + fiPoll + 1500*time.Millisecond
)

func workerEnv(dbURL, id string) []string {
	return []string{
		"DATABASE_URL=" + dbURL,
		"WORKER_ID=" + id,
		"METRICS_ADDR=127.0.0.1:0",
		"LEASE_DURATION=" + fiLease.String(),
		"POLL_INTERVAL=" + fiPoll.String(),
		"WORKER_CONCURRENCY=1",
		"OTEL_EXPORTER_OTLP_ENDPOINT=",
		"REDIS_ADDR=",
		"REPLICA_DATABASE_URL=",
	}
}

func latestRun(t *testing.T, ctx context.Context, st store.Store, jobID string) *model.JobRun {
	t.Helper()
	runs, err := st.ListJobRuns(ctx, jobID, 10)
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if len(runs) == 0 {
		return nil
	}
	if len(runs) > 1 {
		t.Fatalf("job %s has %d runs, want exactly 1 (retries must reuse the same run row)", jobID, len(runs))
	}
	return runs[0]
}

func deadLetterReasons(t *testing.T, ctx context.Context, st *store.PostgresStore, jobID string) []string {
	t.Helper()
	rows, err := st.Pool().Query(ctx, `
		SELECT dl.reason FROM dead_letters dl JOIN job_runs r ON r.id = dl.job_run_id
		WHERE r.job_id = $1 ORDER BY dl.created_at`, jobID)
	if err != nil {
		t.Fatalf("query dead letters: %v", err)
	}
	defer rows.Close()
	var reasons []string
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			t.Fatalf("scan dead letter: %v", err)
		}
		reasons = append(reasons, r)
	}
	return reasons
}

func isTerminal(s model.RunStatus) bool {
	return s == model.RunStatusSucceeded || s == model.RunStatusFailed || s == model.RunStatusDead
}

// TestWorkerKilledMidLease_RunIsReleasedAndCompletes answers "what happens when a
// worker dies?": worker w1 (the real cmd/worker binary) leases a run and starts
// executing it, then is SIGKILLed mid-execution. It never gets to report anything.
// A second worker must reclaim the run after its lease expires and finish it.
//
// The handler side effect is an HTTP call to a test server that counts hits, which
// makes the delivery semantics observable: the side effect is started twice (once
// by the dead worker, once by the survivor) and completes once. That is
// at-least-once delivery, not exactly-once; handlers must be idempotent.
func TestWorkerKilledMidLease_RunIsReleasedAndCompletes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dbURL, st := freshDatabase(t, ctx)

	var hits atomic.Int32
	firstHit := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			close(firstHit)
			// Hang until the calling worker dies (connection closed) or the test ends.
			select {
			case <-release:
			case <-r.Context().Done():
			}
			return
		}
		_, _ = io.WriteString(w, "done")
	}))
	defer srv.Close()
	defer close(release)

	job, err := st.CreateJob(ctx, model.NewJobInput{
		Name:           "http_call",
		Payload:        map[string]any{"url": srv.URL},
		MaxAttempts:    3,
		TimeoutSeconds: 30,
	})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}
	promoter := &scheduler.Promoter{Store: st, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if n, err := promoter.PromoteOnce(ctx); err != nil || n != 1 {
		t.Fatalf("PromoteOnce = %d, %v; want 1, nil", n, err)
	}

	w1 := startProc(t, "worker-w1", workerBin, workerEnv(dbURL, "w1")...)

	select {
	case <-firstHit:
	case <-time.After(15 * time.Second):
		t.Fatal("w1 never started executing the run")
	}
	before := latestRun(t, ctx, st, job.ID)
	if before.Status != model.RunStatusRunning || before.LeasedBy == nil || *before.LeasedBy != "w1" || before.Attempt != 1 {
		t.Fatalf("before kill: want running/leased_by=w1/attempt=1, got %s/%v/%d", before.Status, before.LeasedBy, before.Attempt)
	}
	leaseExpiredAt := *before.LeaseExpiresAt

	w1.kill()
	killedAt := time.Now()

	// Nothing reports the crash: the run must still look owned by w1 right after the kill.
	if r := latestRun(t, ctx, st, job.ID); r.Status != model.RunStatusRunning || *r.LeasedBy != "w1" {
		t.Fatalf("right after kill: want still running/w1, got %s/%v", r.Status, r.LeasedBy)
	}

	startProc(t, "worker-w2", workerBin, workerEnv(dbURL, "w2")...)

	var final *model.JobRun
	eventually(t, fiLease+fiReclaimBound+5*time.Second, "run to finish on w2", func() bool {
		final = latestRun(t, ctx, st, job.ID)
		return final != nil && isTerminal(final.Status)
	})
	recoveredIn := time.Since(killedAt)

	if final.Status != model.RunStatusSucceeded {
		t.Fatalf("final status = %s (error %v), want succeeded", final.Status, final.Error)
	}
	if final.LeasedBy == nil || *final.LeasedBy != "w2" {
		t.Fatalf("final leased_by = %v, want w2", final.LeasedBy)
	}
	if final.Attempt != 2 {
		t.Fatalf("final attempt = %d, want 2 (one crashed attempt + one successful)", final.Attempt)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("side effect invoked %d times, want 2 (at-least-once: dead worker's attempt + retry)", got)
	}
	if code, _ := final.Result["status_code"].(float64); code != 200 {
		t.Fatalf("result = %v, want status_code 200", final.Result)
	}
	if dl := deadLetterReasons(t, ctx, st, job.ID); len(dl) != 0 {
		t.Fatalf("unexpected dead letters: %v", dl)
	}

	// The re-lease happened at most fiReclaimBound after the lease expired. Both
	// timestamps come from the database clock, so this is immune to clock skew
	// between the test process and Postgres.
	reLeaseDelay := final.LeasedAt.Sub(leaseExpiredAt)
	if reLeaseDelay < 0 || reLeaseDelay > fiReclaimBound {
		t.Fatalf("re-leased %s after lease expiry, want within [0, %s]", reLeaseDelay, fiReclaimBound)
	}
	t.Logf("w1 killed; lease expired; w2 re-leased %s after expiry; run succeeded %s after kill (lease=%s poll=%s)",
		reLeaseDelay.Round(time.Millisecond), recoveredIn.Round(time.Millisecond), fiLease, fiPoll)
}

// TestRetryBackoffAndDeadLetter checks the documented retry policy against the
// real store: a failed attempt is requeued on the same run row after
// 2^attempt seconds, and a run that fails on its last allowed attempt lands in
// dead_letters with reason "max attempts exceeded".
func TestRetryBackoffAndDeadLetter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, st := freshDatabase(t, ctx)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	var mu sync.Mutex
	calls := map[string][]time.Time{}
	record := func(name string) int {
		mu.Lock()
		defer mu.Unlock()
		calls[name] = append(calls[name], time.Now())
		return len(calls[name])
	}

	flaky, err := st.CreateJob(ctx, model.NewJobInput{Name: "flaky", MaxAttempts: 3, TimeoutSeconds: 5})
	if err != nil {
		t.Fatalf("create flaky: %v", err)
	}
	doomed, err := st.CreateJob(ctx, model.NewJobInput{Name: "doomed", MaxAttempts: 2, TimeoutSeconds: 5})
	if err != nil {
		t.Fatalf("create doomed: %v", err)
	}
	promoter := &scheduler.Promoter{Store: st, Logger: log}
	if n, err := promoter.PromoteOnce(ctx); err != nil || n != 2 {
		t.Fatalf("PromoteOnce = %d, %v; want 2, nil", n, err)
	}

	pool := worker.NewPool(st, "retry-worker", 2, fiLease, fiPoll, log)
	pool.RegisterHandler("flaky", func(ctx context.Context, job *model.Job, run *model.JobRun) (map[string]any, error) {
		if record("flaky") == 1 {
			return nil, errors.New("transient failure")
		}
		return map[string]any{"ok": true}, nil
	})
	pool.RegisterHandler("doomed", func(ctx context.Context, job *model.Job, run *model.JobRun) (map[string]any, error) {
		record("doomed")
		return nil, errors.New("permanent failure")
	})
	poolCtx, stopPool := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- pool.Run(poolCtx) }()
	defer func() { stopPool(); <-done }()

	eventually(t, 15*time.Second, "both runs to reach a terminal state", func() bool {
		f, d := latestRun(t, ctx, st, flaky.ID), latestRun(t, ctx, st, doomed.ID)
		return f != nil && d != nil && isTerminal(f.Status) && isTerminal(d.Status)
	})

	mu.Lock()
	defer mu.Unlock()

	// Backoff after attempt 1 is 1<<1 = 2s (internal/worker/pool.go). The requeue
	// time is set from the DB clock, so allow a little skew/jitter below 2s.
	const minGap = 1900 * time.Millisecond

	f := latestRun(t, ctx, st, flaky.ID)
	if f.Status != model.RunStatusSucceeded || f.Attempt != 2 || len(calls["flaky"]) != 2 {
		t.Fatalf("flaky: got status=%s attempt=%d calls=%d, want succeeded/2/2", f.Status, f.Attempt, len(calls["flaky"]))
	}
	if gap := calls["flaky"][1].Sub(calls["flaky"][0]); gap < minGap {
		t.Fatalf("flaky: retried after %s, want >= ~2s backoff", gap)
	}
	if dl := deadLetterReasons(t, ctx, st, flaky.ID); len(dl) != 0 {
		t.Fatalf("flaky: unexpected dead letters %v", dl)
	}

	d := latestRun(t, ctx, st, doomed.ID)
	if d.Status != model.RunStatusDead || d.Attempt != 2 || len(calls["doomed"]) != 2 {
		t.Fatalf("doomed: got status=%s attempt=%d calls=%d, want dead/2/2", d.Status, d.Attempt, len(calls["doomed"]))
	}
	if gap := calls["doomed"][1].Sub(calls["doomed"][0]); gap < minGap {
		t.Fatalf("doomed: retried after %s, want >= ~2s backoff", gap)
	}
	if dl := deadLetterReasons(t, ctx, st, doomed.ID); len(dl) != 1 || dl[0] != "max attempts exceeded" {
		t.Fatalf("doomed: dead letters = %v, want exactly [\"max attempts exceeded\"]", dl)
	}
}

// promotionLockKey mirrors the constant in cmd/scheduler/main.go.
const promotionLockKey = 727433001

// leaderApp returns the application_name of every session holding the scheduler's
// promotion advisory lock in this database (Postgres guarantees at most one).
func leaderApp(t *testing.T, ctx context.Context, st *store.PostgresStore) []string {
	t.Helper()
	rows, err := st.Pool().Query(ctx, `
		SELECT a.application_name
		FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
		WHERE l.locktype = 'advisory' AND l.granted
		  AND l.objid::text = $1
		  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
		strconv.Itoa(promotionLockKey))
	if err != nil {
		t.Fatalf("query lock holder: %v", err)
	}
	defer rows.Close()
	var apps []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			t.Fatalf("scan: %v", err)
		}
		apps = append(apps, a)
	}
	return apps
}

// TestSchedulerLeaderFailover runs two real cmd/scheduler processes against the same
// database. Exactly one holds the promotion advisory lock and promotes; when it is
// SIGKILLed, its Postgres session ends, the session-scoped lock is released, and the
// standby must take over and start promoting within about one poll interval.
func TestSchedulerLeaderFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dbURL, st := freshDatabase(t, ctx)

	const poll = 200 * time.Millisecond
	// One poll tick for the standby's TryAcquire, plus slack for the kernel to close
	// the socket and Postgres to end the backend.
	const takeoverBound = poll + 1500*time.Millisecond

	procs := map[string]*proc{}
	for _, name := range []string{"sched-a", "sched-b"} {
		procs[name] = startProc(t, name, schedulerBin,
			"DATABASE_URL="+withAppName(t, dbURL, name),
			"METRICS_ADDR=127.0.0.1:0",
			"POLL_INTERVAL="+poll.String(),
			"OTEL_EXPORTER_OTLP_ENDPOINT=",
		)
	}

	var holders []string
	eventually(t, 15*time.Second, "a scheduler to become leader", func() bool {
		holders = leaderApp(t, ctx, st)
		return len(holders) == 1
	})
	leader := holders[0]
	standby := "sched-a"
	if leader == "sched-a" {
		standby = "sched-b"
	}

	// The leader promotes.
	jobA, err := st.CreateJob(ctx, model.NewJobInput{Name: "echo", MaxAttempts: 1, TimeoutSeconds: 5})
	if err != nil {
		t.Fatalf("create job A: %v", err)
	}
	eventually(t, 5*time.Second, "leader to promote job A", func() bool { return latestRun(t, ctx, st, jobA.ID) != nil })
	// Still exactly one leader after a few ticks (the standby keeps failing TryAcquire).
	time.Sleep(3 * poll)
	if h := leaderApp(t, ctx, st); len(h) != 1 || h[0] != leader {
		t.Fatalf("lock holders = %v, want exactly [%s]", h, leader)
	}

	procs[leader].kill()
	killedAt := time.Now()

	takeover := eventually(t, 10*time.Second, standby+" to take the lock", func() bool {
		h := leaderApp(t, ctx, st)
		return len(h) == 1 && h[0] == standby
	})
	if takeover > takeoverBound {
		t.Fatalf("standby took over %s after the leader was killed, want <= %s", takeover, takeoverBound)
	}

	// The new leader actually does the leader's work, not just hold the lock.
	jobB, err := st.CreateJob(ctx, model.NewJobInput{Name: "echo", MaxAttempts: 1, TimeoutSeconds: 5})
	if err != nil {
		t.Fatalf("create job B: %v", err)
	}
	eventually(t, 5*time.Second, "new leader to promote job B", func() bool { return latestRun(t, ctx, st, jobB.ID) != nil })

	t.Logf("leader %s killed; %s acquired the lock %s later (poll=%s) and promoted a new job %s after the kill",
		leader, standby, takeover.Round(time.Millisecond), poll, time.Since(killedAt).Round(time.Millisecond))
}

// TestCrashLoopingRunIsDeadLettered covers a poison job that kills (or hangs) its
// worker every time. No handler error is ever returned, so the only place that can
// enforce max_attempts is lease reclaim: once the lease of the final allowed attempt
// expires, the run must be dead-lettered instead of being handed to yet another
// worker forever.
func TestCrashLoopingRunIsDeadLettered(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	dbURL, st := freshDatabase(t, ctx)

	var hits atomic.Int32
	started := make(chan struct{}, 10)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		started <- struct{}{}
		select { // every attempt hangs until its worker is killed
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	job, err := st.CreateJob(ctx, model.NewJobInput{
		Name:           "http_call",
		Payload:        map[string]any{"url": srv.URL},
		MaxAttempts:    2,
		TimeoutSeconds: 60,
	})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}
	promoter := &scheduler.Promoter{Store: st, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if n, err := promoter.PromoteOnce(ctx); err != nil || n != 1 {
		t.Fatalf("PromoteOnce = %d, %v; want 1, nil", n, err)
	}

	// Attempts 1 and 2 each crash their worker mid-execution.
	for i, id := range []string{"crash-1", "crash-2"} {
		w := startProc(t, id, workerBin, workerEnv(dbURL, id)...)
		select {
		case <-started:
		case <-time.After(fiLease + fiReclaimBound + 10*time.Second):
			t.Fatalf("%s never started executing the run", id)
		}
		if r := latestRun(t, ctx, st, job.ID); r.Attempt != int16(i+1) || *r.LeasedBy != id {
			t.Fatalf("%s: run attempt=%d leased_by=%v, want %d/%s", id, r.Attempt, r.LeasedBy, i+1, id)
		}
		w.kill()
	}

	// A healthy worker comes up. It must not execute attempt 3; its janitor must
	// dead-letter the run once the final lease expires.
	startProc(t, "healthy", workerBin, workerEnv(dbURL, "healthy")...)
	var final *model.JobRun
	eventually(t, fiLease+fiReclaimBound+5*time.Second, "crash-looping run to be dead-lettered", func() bool {
		final = latestRun(t, ctx, st, job.ID)
		return isTerminal(final.Status)
	})
	time.Sleep(fiReclaimBound) // give a wrongly re-leased attempt time to show up

	if final.Status != model.RunStatusDead || final.Attempt != 2 {
		t.Fatalf("final: status=%s attempt=%d, want dead/2", final.Status, final.Attempt)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("handler started %d times, want 2 (= max_attempts)", got)
	}
	if dl := deadLetterReasons(t, ctx, st, job.ID); len(dl) != 1 || dl[0] != "lease expired after max attempts" {
		t.Fatalf("dead letters = %v, want exactly [\"lease expired after max attempts\"]", dl)
	}
}

// TestLongRunningJobKeepsItsLease runs a job that takes several lease durations to
// finish while a second worker's janitor is watching. The executing worker must
// keep renewing its lease, so the run is never reclaimed and executes exactly once.
func TestLongRunningJobKeepsItsLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, st := freshDatabase(t, ctx)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	const lease = 1 * time.Second
	const work = 3500 * time.Millisecond // 3.5 lease durations

	var invocations atomic.Int32
	slow := func(ctx context.Context, job *model.Job, run *model.JobRun) (map[string]any, error) {
		invocations.Add(1)
		select {
		case <-time.After(work):
			return map[string]any{"ok": true}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	job, err := st.CreateJob(ctx, model.NewJobInput{Name: "slow", MaxAttempts: 3, TimeoutSeconds: 30})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}
	promoter := &scheduler.Promoter{Store: st, Logger: log}
	if n, err := promoter.PromoteOnce(ctx); err != nil || n != 1 {
		t.Fatalf("PromoteOnce = %d, %v; want 1, nil", n, err)
	}

	poolCtx, stopPools := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, id := range []string{"long-1", "long-2"} {
		p := worker.NewPool(st, id, 1, lease, fiPoll, log)
		p.RegisterHandler("slow", slow)
		wg.Add(1)
		go func() { defer wg.Done(); _ = p.Run(poolCtx) }()
	}
	defer func() { stopPools(); wg.Wait() }()

	var final *model.JobRun
	eventually(t, 20*time.Second, "slow run to finish", func() bool {
		final = latestRun(t, ctx, st, job.ID)
		return final != nil && isTerminal(final.Status)
	})
	time.Sleep(500 * time.Millisecond) // let a duplicate execution, if any, register

	if got := invocations.Load(); got != 1 {
		t.Fatalf("handler ran %d times, want 1 (lease must be renewed while the handler runs)", got)
	}
	if final.Status != model.RunStatusSucceeded || final.Attempt != 1 {
		t.Fatalf("final: status=%s attempt=%d, want succeeded/1", final.Status, final.Attempt)
	}
}

// TestStaleLeaseHolderCannotOverwriteRun is the duplicate-delivery / zombie-worker
// case at the store level: w1's lease expires (it was paused, partitioned, or its
// result arrived between renewal ticks), the run is reclaimed and re-leased to w2,
// and then w1 comes back and tries to write. Every lease-fenced write from w1 must
// be rejected with ErrLeaseLost, before and after w2 finishes. Without fencing,
// w1's late FailRun(requeue=true) would flip w2's succeeded run back to pending and
// run the job a third time.
func TestStaleLeaseHolderCannotOverwriteRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, st := freshDatabase(t, ctx)

	job, err := st.CreateJob(ctx, model.NewJobInput{Name: "echo", MaxAttempts: 3, TimeoutSeconds: 5})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}
	if _, err := st.CreateRun(ctx, job.ID, 0, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("create run: %v", err)
	}

	runA, _, err := st.LeaseNextRun(ctx, "w1", 200*time.Millisecond)
	if err != nil || runA == nil {
		t.Fatalf("w1 lease: run=%v err=%v", runA, err)
	}
	stale := store.LeaseOf(runA, "w1")
	if err := st.MarkRunning(ctx, stale); err != nil {
		t.Fatalf("w1 mark running: %v", err)
	}

	time.Sleep(300 * time.Millisecond) // w1's lease expires
	if requeued, dead, err := st.ReclaimExpiredLeases(ctx); err != nil || requeued != 1 || dead != 0 {
		t.Fatalf("reclaim = %d requeued, %d dead, %v; want 1, 0, nil", requeued, dead, err)
	}
	runB, _, err := st.LeaseNextRun(ctx, "w2", 30*time.Second)
	if err != nil || runB == nil || runB.ID != runA.ID || runB.Attempt != 2 {
		t.Fatalf("w2 lease: run=%+v err=%v; want same run at attempt 2", runB, err)
	}
	current := store.LeaseOf(runB, "w2")

	staleWrites := func(when string) {
		t.Helper()
		for name, write := range map[string]func() error{
			"ExtendLease": func() error { return st.ExtendLease(ctx, stale, time.Minute) },
			"MarkRunning": func() error { return st.MarkRunning(ctx, stale) },
			"CompleteRun": func() error { return st.CompleteRun(ctx, stale, map[string]any{"from": "w1"}) },
			"FailRun/requeue": func() error {
				return st.FailRun(ctx, stale, "late failure from w1", true, 0)
			},
			"FailRun/final": func() error { return st.FailRun(ctx, stale, "late failure from w1", false, 0) },
			"MarkDead":      func() error { return st.MarkDead(ctx, stale, "late dead from w1") },
			// Same worker ID, older attempt: the attempt number alone must fence it.
			"CompleteRun/old-attempt-same-worker": func() error {
				return st.CompleteRun(ctx, store.Lease{RunID: runB.ID, WorkerID: "w2", Attempt: 1}, nil)
			},
		} {
			if err := write(); !errors.Is(err, store.ErrLeaseLost) {
				t.Errorf("%s: stale %s returned %v, want ErrLeaseLost", when, name, err)
			}
		}
	}

	staleWrites("while w2 holds the lease")
	if r := latestRun(t, ctx, st, job.ID); r.Status != model.RunStatusLeased || *r.LeasedBy != "w2" || r.Attempt != 2 {
		t.Fatalf("after stale writes: status=%s leased_by=%v attempt=%d, want leased/w2/2", r.Status, r.LeasedBy, r.Attempt)
	}

	if err := st.MarkRunning(ctx, current); err != nil {
		t.Fatalf("w2 mark running: %v", err)
	}
	if err := st.CompleteRun(ctx, current, map[string]any{"from": "w2"}); err != nil {
		t.Fatalf("w2 complete: %v", err)
	}

	staleWrites("after w2 completed")
	final := latestRun(t, ctx, st, job.ID)
	if final.Status != model.RunStatusSucceeded || final.Result["from"] != "w2" {
		t.Fatalf("final: status=%s result=%v, want succeeded with w2's result", final.Status, final.Result)
	}
	if dl := deadLetterReasons(t, ctx, st, job.ID); len(dl) != 0 {
		t.Fatalf("stale writes created dead letters: %v", dl)
	}
	// The owner's own terminal write can't be repeated either.
	if err := st.CompleteRun(ctx, current, nil); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("second CompleteRun by owner returned %v, want ErrLeaseLost", err)
	}
}

// TestSplitBrainPromotersCannotDoubleFire simulates two schedulers that both believe
// they are leader (e.g. the old leader is mid-PromoteOnce when its lock connection
// drops and the standby takes over). PromoteOnce's HasActiveRun check and its
// CreateRun insert are separate statements, so only a database constraint can stop
// both from creating a run for the same job.
func TestSplitBrainPromotersCannotDoubleFire(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, st := freshDatabase(t, ctx)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	first, err := st.CreateJob(ctx, model.NewJobInput{Name: "echo", MaxAttempts: 1, TimeoutSeconds: 5})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}
	if _, err := st.CreateRun(ctx, first.ID, 0, time.Now()); err != nil {
		t.Fatalf("first CreateRun: %v", err)
	}
	if _, err := st.CreateRun(ctx, first.ID, 0, time.Now()); !errors.Is(err, store.ErrActiveRunExists) {
		t.Errorf("second CreateRun for a job with an active run returned %v, want ErrActiveRunExists", err)
	}

	const jobs = 100
	ids := make([]string, 0, jobs)
	for i := 0; i < jobs; i++ {
		j, err := st.CreateJob(ctx, model.NewJobInput{Name: "echo", MaxAttempts: 1, TimeoutSeconds: 5})
		if err != nil {
			t.Fatalf("create job: %v", err)
		}
		ids = append(ids, j.ID)
	}

	// Eight "leaders" promote the same set of jobs at the same instant.
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			p := &scheduler.Promoter{Store: st, Logger: log}
			if _, err := p.PromoteOnce(ctx); err != nil {
				t.Errorf("PromoteOnce: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()

	for _, id := range ids {
		runs, err := st.ListJobRuns(ctx, id, 10)
		if err != nil {
			t.Fatalf("list runs: %v", err)
		}
		if len(runs) != 1 {
			t.Fatalf("job %s has %d runs after concurrent promotion, want 1", id, len(runs))
		}
	}
}
