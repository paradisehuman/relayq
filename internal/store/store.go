// Package store defines the persistence contract shared by every queue backend.
package store

import (
	"context"
	"errors"
	"time"

	"github.com/paradisehuman/relayq/internal/job"
)

var (
	// ErrNotFound means no job has the given ID.
	ErrNotFound = errors.New("job not found")
	// ErrLeaseLost means the caller no longer owns the job: its lease expired
	// and the job was reaped, and possibly claimed by someone else.
	ErrLeaseLost = errors.New("lease lost")
	// ErrConflict means the job's current state does not allow the operation.
	ErrConflict = errors.New("operation not allowed in the job's current state")
)

// LeaseExpiredReason is recorded as the last error of a reaped job.
const LeaseExpiredReason = "lease expired: the worker crashed, stalled or lost its connection"

// Ref identifies one claim of one job.
type Ref struct {
	ID    int64
	Fence int64
}

// RefOf returns the reference for a claimed job.
func RefOf(j job.Job) Ref { return Ref{ID: j.ID, Fence: j.Fence} }

// ClaimParams selects what to claim and for whom.
type ClaimParams struct {
	Worker string
	Types  []string
	Limit  int
	Lease  time.Duration
}

// Filter selects jobs to list, newest first.
type Filter struct {
	State  job.State // empty for any
	Type   string    // empty for any
	Before int64     // only IDs below this; zero for no bound
	Limit  int
}

// Stats counts jobs by state. Pending jobs are split by whether they are due.
type Stats struct {
	Ready     int64 `json:"ready"`
	Scheduled int64 `json:"scheduled"`
	Running   int64 `json:"running"`
	Succeeded int64 `json:"succeeded"`
	Dead      int64 `json:"dead"`
}

// Reaped counts what happened to jobs whose lease had expired.
type Reaped struct {
	Retried int64
	Dead    int64
}

// Store is a queue backend. Implementations are safe for concurrent use.
//
// Methods taking a Ref return ErrLeaseLost unless that exact claim still holds
// the job.
type Store interface {
	// Enqueue adds a job. If the idempotency key is already in use it returns
	// the existing job and false.
	Enqueue(ctx context.Context, spec job.Spec) (j job.Job, created bool, err error)

	// Claim moves up to Limit due jobs to running, oldest due first, and
	// counts an attempt against each.
	Claim(ctx context.Context, p ClaimParams) ([]job.Job, error)
	// Extend renews the lease on a running job.
	Extend(ctx context.Context, ref Ref, lease time.Duration) error
	// Complete marks a job succeeded.
	Complete(ctx context.Context, ref Ref) error
	// Retry returns a failed job to the queue after a delay.
	Retry(ctx context.Context, ref Ref, delay time.Duration, reason string) error
	// Bury moves a failed job to the dead-letter queue.
	Bury(ctx context.Context, ref Ref, reason string) error
	// Release returns a job to the queue at once and refunds the attempt.
	Release(ctx context.Context, ref Ref) error
	// ReapExpired recovers running jobs whose lease has run out. The attempt
	// stays counted, so a job that keeps killing its worker ends up dead.
	ReapExpired(ctx context.Context) (Reaped, error)

	Get(ctx context.Context, id int64) (job.Job, error)
	List(ctx context.Context, f Filter) ([]job.Job, error)
	// Requeue gives a dead job a fresh set of attempts.
	Requeue(ctx context.Context, id int64) (job.Job, error)
	// Delete removes a job that is not running.
	Delete(ctx context.Context, id int64) error
	// Prune deletes succeeded jobs that finished longer than age ago.
	Prune(ctx context.Context, age time.Duration) (int64, error)
	Stats(ctx context.Context) (Stats, error)

	// Wake receives a value when work may have become available. It is only a
	// hint: wake-ups can be missed, so consumers must also poll.
	Wake() <-chan struct{}
	Ping(ctx context.Context) error
	Close()
}
