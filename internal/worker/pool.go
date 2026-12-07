package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	"github.com/dharshini0107/nexus/internal/storage"
)

type Handler func(
	ctx context.Context,
	payload json.RawMessage,
) (json.RawMessage, error)

type Pool struct {
	store             storage.JobStore
	handlers          map[string]Handler
	concurrency       int
	pollInterval      time.Duration
	jobTimeout        time.Duration
	leaseDuration     time.Duration
	heartbeatInterval time.Duration
}

func NewPool(store storage.JobStore, concurrency int) *Pool {
	if concurrency < 1 {
		concurrency = 1
	}

	return &Pool{
		store:             store,
		handlers:          make(map[string]Handler),
		concurrency:       concurrency,
		pollInterval:      500 * time.Millisecond,
		jobTimeout:        30 * time.Second,
		leaseDuration:     30 * time.Second,
		heartbeatInterval: 10 * time.Second,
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

		job, err := p.store.ClaimNext(
			ctx,
			workerID,
			p.leaseDuration,
		)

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

			select {
			case <-ctx.Done():
				return
			case <-time.After(p.pollInterval):
				continue
			}
		}

		p.execute(ctx, workerID, job)
	}
}

func (p *Pool) execute(
	ctx context.Context,
	workerID string,
	job jobs.Job,
) {
	handler, exists := p.handlers[job.Type]
	if !exists {
		err := p.store.Fail(
			ctx,
			job.ID,
			workerID,
			job.FencingToken,
			"no handler registered for job type",
		)
		if err != nil {
			log.Printf("%s: failed to mark job: %v", workerID, err)
		}
		return
	}

	jobCtx, cancelJob := context.WithTimeout(ctx, p.jobTimeout)
	defer cancelJob()

	heartbeatCtx, stopHeartbeat := context.WithCancel(jobCtx)
	heartbeatDone := make(chan error, 1)

	go func() {
		ticker := time.NewTicker(p.heartbeatInterval)
		defer ticker.Stop()

		for {
			select {
			case <-heartbeatCtx.Done():
				heartbeatDone <- nil
				return

			case <-ticker.C:
				err := p.store.Heartbeat(
					heartbeatCtx,
					job.ID,
					workerID,
					job.FencingToken,
					p.leaseDuration,
				)

				if err != nil {
					heartbeatDone <- err
					cancelJob()
					return
				}
			}
		}
	}()

	result, executionErr := handler(jobCtx, job.Payload)

	stopHeartbeat()
	heartbeatErr := <-heartbeatDone

	if heartbeatErr != nil {
		log.Printf(
			"%s: heartbeat failed for job %s: %v",
			workerID,
			job.ID,
			heartbeatErr,
		)
		return
	}

	if executionErr != nil {
		if ctx.Err() != nil {
			return
		}

		err := p.store.Fail(
			ctx,
			job.ID,
			workerID,
			job.FencingToken,
			executionErr.Error(),
		)
		if err != nil {
			log.Printf("%s: failed to mark job: %v", workerID, err)
		}
		return
	}

	if jobCtx.Err() != nil {
		return
	}

	err := p.store.Complete(
		ctx,
		job.ID,
		workerID,
		job.FencingToken,
		result,
	)
	if err != nil {
		log.Printf("%s: failed to complete job: %v", workerID, err)
	}
}
