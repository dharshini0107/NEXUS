package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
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
	instanceID        string
	pollInterval      time.Duration
	jobTimeout        time.Duration
	leaseDuration     time.Duration
	heartbeatInterval time.Duration
	metrics           metrics
}

func newInstanceID() string {
	b := make([]byte, 16)

	if _, err := rand.Read(b); err == nil {
		return hex.EncodeToString(b)
	}

	// Fallback identity if the system random source fails.
	slog.Warn("cryptographic random source unavailable; using fallback instance ID")
	return fmt.Sprintf("pid-%d-%d", os.Getpid(), time.Now().UnixNano())
}

func NewPool(store storage.JobStore, concurrency int) *Pool {
	if concurrency < 1 {
		concurrency = 1
	}

	return &Pool{
		store:             store,
		handlers:          make(map[string]Handler),
		concurrency:       concurrency,
		instanceID:        newInstanceID(),
		pollInterval:      500 * time.Millisecond,
		jobTimeout:        30 * time.Second,
		leaseDuration:     30 * time.Second,
		heartbeatInterval: 10 * time.Second,
	}
}

func (p *Pool) Register(jobType string, handler Handler) {
	p.handlers[jobType] = handler
	slog.Info("job handler registered", "job_type", jobType)
}

func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup

	slog.Info(
		"worker pool starting",
		"instance_id", p.instanceID,
		"concurrency", p.concurrency,
		"poll_interval", p.pollInterval.String(),
		"job_timeout", p.jobTimeout.String(),
		"lease_duration", p.leaseDuration.String(),
	)

	for i := 0; i < p.concurrency; i++ {
		wg.Add(1)
		workerID := fmt.Sprintf("%s/worker-%d", p.instanceID, i+1)

		go func() {
			defer wg.Done()
			p.work(ctx, workerID)
		}()
	}

	wg.Wait()
	slog.Info("worker pool stopped")
}

func (p *Pool) work(ctx context.Context, workerID string) {
	p.metrics.activeWorkers.Add(1)
	defer p.metrics.activeWorkers.Add(-1)

	slog.Info("worker started", "worker_id", workerID)
	defer slog.Info("worker stopped", "worker_id", workerID)

	for {
		if ctx.Err() != nil {
			return
		}

		job, err := p.store.ClaimNext(ctx, workerID, p.leaseDuration)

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

			p.metrics.claimErrors.Add(1)
			slog.Error(
				"job claim failed",
				"worker_id", workerID,
				"error", err,
			)

			select {
			case <-ctx.Done():
				return
			case <-time.After(p.pollInterval):
				continue
			}
		}

		p.metrics.jobsClaimed.Add(1)

		slog.Info(
			"job claimed",
			"worker_id", workerID,
			"job_id", job.ID,
			"job_type", job.Type,
			"attempt", job.Attempt,
			"max_attempts", job.MaxAttempts,
			"fencing_token", job.FencingToken,
		)

		p.execute(ctx, workerID, job)
	}
}

func (p *Pool) execute(
	ctx context.Context,
	workerID string,
	job jobs.Job,
) {
	p.metrics.activeJobs.Add(1)
	defer p.metrics.activeJobs.Add(-1)

	attrs := []any{
		"worker_id", workerID,
		"job_id", job.ID,
		"job_type", job.Type,
		"attempt", job.Attempt,
		"max_attempts", job.MaxAttempts,
		"fencing_token", job.FencingToken,
	}

	handler, exists := p.handlers[job.Type]
	if !exists {
		p.metrics.handlerErrors.Add(1)

		slog.Error(
			"job handler missing",
			append(attrs, "error", "no handler registered for job type")...,
		)

		err := p.store.Fail(
			ctx,
			job.ID,
			workerID,
			job.FencingToken,
			"no handler registered for job type",
		)

		if err != nil {
			p.metrics.storageUpdateErrors.Add(1)
			slog.Error(
				"job failure could not be persisted",
				append(attrs, "error", err)...,
			)
		} else {
			p.metrics.failuresRecorded.Add(1)
			slog.Warn("job failure persisted", attrs...)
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

	startedAt := time.Now()
	slog.Info("job execution started", attrs...)

	result, executionErr := handler(jobCtx, job.Payload)
	duration := time.Since(startedAt)

	p.metrics.executionDurationNS.Add(duration.Nanoseconds())
	p.metrics.executionCount.Add(1)

	stopHeartbeat()
	heartbeatErr := <-heartbeatDone

	if heartbeatErr != nil {
		p.metrics.heartbeatErrors.Add(1)

		slog.Error(
			"job heartbeat failed; execution ownership may be lost",
			append(attrs,
				"error", heartbeatErr,
				"execution_duration", duration.String(),
			)...,
		)
		return
	}

	if executionErr != nil {
		p.metrics.handlerErrors.Add(1)

		if ctx.Err() != nil {
			slog.Warn(
				"job execution interrupted by worker shutdown",
				append(attrs, "execution_duration", duration.String())...,
			)
			return
		}

		if errors.Is(jobCtx.Err(), context.DeadlineExceeded) {
			slog.Warn(
				"job execution timed out",
				append(attrs, "execution_duration", duration.String())...,
			)
		} else {
			slog.Error(
				"job handler returned an error",
				append(attrs,
					"error", executionErr,
					"execution_duration", duration.String(),
				)...,
			)
		}

		err := p.store.Fail(
			ctx,
			job.ID,
			workerID,
			job.FencingToken,
			executionErr.Error(),
		)

		if err != nil {
			p.metrics.storageUpdateErrors.Add(1)
			slog.Error(
				"job failure could not be persisted",
				append(attrs, "error", err)...,
			)
		} else {
			p.metrics.failuresRecorded.Add(1)
			slog.Warn(
				"job failure persisted",
				append(attrs, "execution_duration", duration.String())...,
			)
		}
		return
	}

	if jobCtx.Err() != nil {
		slog.Warn(
			"job result discarded because execution context ended",
			append(attrs, "context_error", jobCtx.Err().Error())...,
		)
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
		p.metrics.storageUpdateErrors.Add(1)
		slog.Error(
			"job completion could not be persisted",
			append(attrs, "error", err)...,
		)
		return
	}

	p.metrics.jobsCompleted.Add(1)

	slog.Info(
		"job completed",
		append(attrs, "execution_duration", duration.String())...,
	)
}
