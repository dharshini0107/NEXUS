
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/dharshini0107/nexus/internal/storage"
)

type Handler func(
	ctx context.Context,
	payload json.RawMessage,
) (json.RawMessage, error)

type Pool struct {
	store        storage.JobStore
	handlers     map[string]Handler
	concurrency  int
	pollInterval time.Duration
	jobTimeout   time.Duration
}

func NewPool(
	store storage.JobStore,
	concurrency int,
) *Pool {
	return &Pool{
		store:        store,
		handlers:     make(map[string]Handler),
		concurrency:  concurrency,
		pollInterval: 500 * time.Millisecond,
		jobTimeout:   30 * time.Second,
	}
}

func (p *Pool) Register(jobType string, handler Handler) {
	p.handlers[jobType] = handler
}

func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup

	for i := 0; i < p.concurrency; i++ {
		wg.Add(1)

		workerID := fmt.Sprintf("worker-%d", i+1)

		go func() {
			defer wg.Done()
			p.work(ctx, workerID)
		}()
	}

	wg.Wait()
}

func (p *Pool) work(ctx context.Context, workerID string) {
	for {
		if ctx.Err() != nil {
			return
		}

		job, err := p.store.ClaimNext(ctx, workerID)

		if errors.Is(err, storage.ErrNoJobs) {
			select {
			case <-ctx.Done():
				return
			case <-time.After(p.pollInterval):
				continue
			}
		}

		if err != nil {
			if ctx.Err() != nil {
				return
			}

			log.Printf("%s: claim failed: %v", workerID, err)
			time.Sleep(p.pollInterval)
			continue
		}

		handler, exists := p.handlers[job.Type]
		if !exists {
			err := p.store.Fail(
				ctx, job.ID, workerID,
				"no handler registered for job type",
			)
			if err != nil {
				log.Printf("%s: failed to mark job: %v", workerID, err)
			}
			continue
		}

		jobCtx, cancel := context.WithTimeout(ctx, p.jobTimeout)

		result, executionErr := handler(jobCtx, job.Payload)
		cancel()

		if executionErr != nil {
			err := p.store.Fail(
				ctx, job.ID, workerID, executionErr.Error(),
			)
			if err != nil {
				log.Printf("%s: failed to mark job: %v", workerID, err)
			}
			continue
		}

		err = p.store.Complete(
			ctx, job.ID, workerID, result,
		)
		if err != nil {
			log.Printf("%s: failed to complete job: %v", workerID, err)
		}
	}
}
