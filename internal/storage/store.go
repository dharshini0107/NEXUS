package storage

import (
	"context"
	"errors"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

var (
	ErrNotFound            = errors.New("job not found")
	ErrNoJobs              = errors.New("no queued jobs available")
	ErrOwnershipLost       = errors.New("job ownership lost")
	ErrNotCancellable      = errors.New("job cannot be cancelled")
	ErrNotRetryable        = errors.New("job is not eligible for retry")
	ErrIdempotencyConflict = errors.New("idempotency key reused with different request")
	ErrScheduledInPast     = errors.New("scheduled time is in the past")
)

type QueueStats struct {
	Queued                  int64
	Running                 int64
	Completed               int64
	Dead                    int64
	Cancelled               int64
	OldestQueuedWaitSeconds float64
}

type JobStore interface {
	Create(ctx context.Context, job jobs.Job) error
	CreateIdempotent(
		ctx context.Context,
		job jobs.Job,
		key string,
		fingerprint string,
		validateSchedule bool,
	) (jobs.Job, bool, error)

	Get(ctx context.Context, id string) (jobs.Job, error)
	ClaimNext(ctx context.Context, workerID string, leaseDuration time.Duration) (jobs.Job, error)
	Heartbeat(ctx context.Context, id, workerID string, fencingToken int64, leaseDuration time.Duration) error
	Complete(ctx context.Context, id, workerID string, fencingToken int64, result []byte) error
	Fail(ctx context.Context, id, workerID string, fencingToken int64, reason string) error
	ListDead(ctx context.Context, limit int) ([]jobs.Job, error)
	RetryDead(ctx context.Context, id string) error
	Cancel(ctx context.Context, id string) error
	QueueStats(ctx context.Context) (QueueStats, error)
}
