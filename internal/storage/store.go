
package storage

import (
	"context"
	"errors"

	"github.com/dharshini0107/nexus/internal/jobs"
)

var (
	ErrNotFound = errors.New("job not found")
	ErrNoJobs   = errors.New("no queued jobs available")
)

type JobStore interface {
	Create(ctx context.Context, job jobs.Job) error
	Get(ctx context.Context, id string) (jobs.Job, error)
	ClaimNext(ctx context.Context, workerID string) (jobs.Job, error)
}
