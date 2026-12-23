// Package store defines the persistence contract used by the api, scheduler and worker
// services. The only production implementation is Postgres (internal/store/postgres.go),
// but code that only needs Store should depend on this interface, not the concrete type,
// so tests can substitute an in-memory fake.
package store

import (
	"context"
	"errors"
	"time"

	"github.com/manavsingla/taskflow/internal/model"
)

// ErrNotFound is returned by Get*/single-row lookups when nothing matches.
var ErrNotFound = errors.New("store: not found")

// ErrIdempotencyConflict is returned by CreateJob when the given idempotency key
// already exists for a different job.
var ErrIdempotencyConflict = errors.New("store: idempotency key already used")

type Store interface {
	// --- Jobs ---
	CreateJob(ctx context.Context, in model.NewJobInput) (*model.Job, error)
	GetJob(ctx context.Context, id string) (*model.Job, error)
	// GetJobByIdempotencyKey returns ErrNotFound if no job has this key. Used by the API
	// to make POST /v1/jobs idempotent: a retried create with the same key returns the
	// original job instead of erroring or creating a duplicate.
	GetJobByIdempotencyKey(ctx context.Context, key string) (*model.Job, error)
	ListJobs(ctx context.Context, status *model.JobStatus, limit, offset int) ([]*model.Job, error)
	UpdateJobStatus(ctx context.Context, id string, status model.JobStatus) error
	ListDependencies(ctx context.Context, jobID string) ([]string, error)

	// --- Runs: scheduling / promotion ---
	// LatestRunForJob returns the most recently created run for a job, or ErrNotFound if none exists.
	LatestRunForJob(ctx context.Context, jobID string) (*model.JobRun, error)
	// HasActiveRun reports whether jobID has a run in pending/leased/running state
	// (used to avoid double-scheduling the same job concurrently).
	HasActiveRun(ctx context.Context, jobID string) (bool, error)
	// CreateRun inserts a new pending run for jobID.
	CreateRun(ctx context.Context, jobID string, priority int16, scheduledAt time.Time) (*model.JobRun, error)

	// --- Runs: worker lease lifecycle ---
	// LeaseNextRun atomically claims the highest-priority, oldest eligible pending run
	// (implemented via SELECT ... FOR UPDATE SKIP LOCKED) and marks it leased by workerID
	// until leaseDuration elapses. Returns (nil, nil, nil) if no run is available.
	LeaseNextRun(ctx context.Context, workerID string, leaseDuration time.Duration) (*model.JobRun, *model.Job, error)
	// ExtendLease pushes lease_expires_at forward; called every LeaseDuration/3 by the
	// worker while a run is executing so a slow-but-alive worker isn't reaped. Returns
	// ErrNotFound if workerID no longer holds the lease (it was reclaimed).
	ExtendLease(ctx context.Context, runID string, workerID string, extend time.Duration) error
	MarkRunning(ctx context.Context, runID string) error
	CompleteRun(ctx context.Context, runID string, result map[string]any) error
	// FailRun records an error. If requeue is true the run goes back to pending with
	// attempt+1 and scheduled_at = now+backoff; otherwise (attempts exhausted) the
	// caller should follow up with MarkDead.
	FailRun(ctx context.Context, runID string, errMsg string, requeue bool, backoff time.Duration) error
	MarkDead(ctx context.Context, runID string, reason string) error
	// ReclaimExpiredLeases handles every leased/running run whose lease has expired
	// (crash recovery for workers that died or hung mid-execution): if attempts remain
	// it goes back to pending; if the expired lease was its last allowed attempt it is
	// marked dead and dead-lettered. Returns how many runs went each way.
	ReclaimExpiredLeases(ctx context.Context) (requeued int, deadLettered int, err error)

	GetRun(ctx context.Context, id string) (*model.JobRun, error)
	ListJobRuns(ctx context.Context, jobID string, limit int) ([]*model.JobRun, error)
	// CountPendingRuns is used to publish the taskflow_queue_depth gauge.
	CountPendingRuns(ctx context.Context) (int, error)

	// --- Workers ---
	UpsertWorkerHeartbeat(ctx context.Context, workerID, hostname string) error
	ListWorkers(ctx context.Context) ([]*model.Worker, error)

	Close()
}
