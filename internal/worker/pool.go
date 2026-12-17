package worker

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand"
	"os"
	"reflect"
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

	if _, err := crand.Read(b); err == nil {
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

// ConfigureTiming overrides worker timing values. Non-positive values are ignored.
func (p *Pool) ConfigureTiming(poll, jobTimeout, lease, heartbeat time.Duration) {
	if poll > 0 {
		p.pollInterval = poll
	}
	if jobTimeout > 0 {
		p.jobTimeout = jobTimeout
	}
	if lease > 0 {
		p.leaseDuration = lease
	}
	if heartbeat > 0 && heartbeat < lease {
		p.heartbeatInterval = heartbeat
	}
}

func (p *Pool) Register(jobType string, handler Handler) {
	p.handlers[jobType] = handler
	slog.Info("job handler registered", "job_type", jobType)
}

func (p *Pool) Run(ctx context.Context) { p.run(ctx, false) }

// RunWithDrain stops claiming new jobs after cancellation while allowing
// already-claimed handlers to finish or reach their configured job timeout.
func (p *Pool) RunWithDrain(ctx context.Context) { p.run(ctx, true) }

func (p *Pool) run(ctx context.Context, drain bool) {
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
			p.work(ctx, workerID, drain)
		}()
	}

	wg.Wait()
	slog.Info("worker pool stopped")
}

func (p *Pool) work(ctx context.Context, workerID string, drain bool) {
	p.metrics.activeWorkers.Add(1)
	defer p.metrics.activeWorkers.Add(-1)

	slog.Info("worker started", "worker_id", workerID)
	defer slog.Info("worker stopped", "worker_id", workerID)

	consecutiveClaimErrors := 0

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
			consecutiveClaimErrors = 0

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

			consecutiveClaimErrors++
			p.metrics.claimErrors.Add(1)

			retryDelay := p.claimRetryDelay(consecutiveClaimErrors)

			slog.Error(
				"job claim failed; retrying",
				"worker_id", workerID,
				"consecutive_errors", consecutiveClaimErrors,
				"retry_after", retryDelay.String(),
				"error", err,
			)

			timer := time.NewTimer(retryDelay)

			select {
			case <-ctx.Done():
				if !timer.Stop() {
					<-timer.C
				}
				return

			case <-timer.C:
				continue
			}
		}

		consecutiveClaimErrors = 0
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

		p.execute(ctx, workerID, job, drain)
	}
}

func jsonResultsEqual(a, b []byte) bool {
	var left, right any

	decode := func(data []byte, target *any) error {
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.UseNumber()

		if err := decoder.Decode(target); err != nil {
			return err
		}

		var extra any
		if err := decoder.Decode(&extra); err != io.EOF {
			if err == nil {
				return errors.New("multiple JSON values")
			}
			return err
		}

		return nil
	}

	if decode(a, &left) != nil || decode(b, &right) != nil {
		return false
	}

	return reflect.DeepEqual(left, right)
}

func (p *Pool) completeWithReconciliation(
	ctx context.Context,
	jobID string,
	workerID string,
	fencingToken int64,
	result []byte,
) error {
	err := p.store.Complete(
		ctx,
		jobID,
		workerID,
		fencingToken,
		result,
	)
	if err == nil {
		return nil
	}

	// The write may have committed even though its response was lost.
	// Use a bounded read that can still run during worker shutdown.
	reconcileCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		2*time.Second,
	)
	defer cancel()

	saved, readErr := p.store.Get(reconcileCtx, jobID)

	if readErr == nil &&
		saved.Status == "completed" &&
		saved.FencingToken == fencingToken &&
		jsonResultsEqual(saved.Result, result) {
		slog.Warn(
			"completion confirmed after ambiguous storage response",
			"job_id", jobID,
			"fencing_token", fencingToken,
		)
		return nil
	}

	if readErr != nil {
		return fmt.Errorf(
			"%w; completion reconciliation failed: %v",
			err,
			readErr,
		)
	}

	return fmt.Errorf(
		"%w; observed status=%s fencing_token=%d",
		err,
		saved.Status,
		saved.FencingToken,
	)
}

func (p *Pool) failWithReconciliation(
	ctx context.Context,
	jobID string,
	workerID string,
	fencingToken int64,
	reason string,
) error {
	err := p.store.Fail(
		ctx,
		jobID,
		workerID,
		fencingToken,
		reason,
	)
	if err == nil {
		return nil
	}

	reconcileCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		2*time.Second,
	)
	defer cancel()

	saved, readErr := p.store.Get(reconcileCtx, jobID)

	if readErr == nil &&
		(saved.Status == "queued" || saved.Status == "dead") &&
		saved.FencingToken == fencingToken &&
		saved.Error == reason {
		slog.Warn(
			"failure confirmed after ambiguous storage response",
			"job_id", jobID,
			"fencing_token", fencingToken,
			"status", saved.Status,
		)
		return nil
	}

	if readErr != nil {
		return fmt.Errorf(
			"%w; failure reconciliation failed: %v",
			err,
			readErr,
		)
	}

	return fmt.Errorf(
		"%w; observed status=%s fencing_token=%d",
		err,
		saved.Status,
		saved.FencingToken,
	)
}

func (p *Pool) execute(
	ctx context.Context,
	workerID string,
	job jobs.Job,
	drain bool,
) {
	executionCtx := ctx
	if drain {
		executionCtx = context.WithoutCancel(ctx)
	}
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

		err := p.failWithReconciliation(
			executionCtx,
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

	jobCtx, cancelJob := context.WithTimeout(executionCtx, p.jobTimeout)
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
				// A heartbeat must not block until the entire job timeout.
				// Bound it to half the lease duration so ownership loss is
				// detected while there is still time for the lease to expire.
				heartbeatCallCtx, cancelHeartbeat := context.WithTimeout(
					heartbeatCtx,
					p.leaseDuration/2,
				)

				err := p.store.Heartbeat(
					heartbeatCallCtx,
					job.ID,
					workerID,
					job.FencingToken,
					p.leaseDuration,
				)

				cancelHeartbeat()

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
		if errors.Is(heartbeatErr, storage.ErrOwnershipLost) {
			checkCtx, cancel := context.WithTimeout(
				context.WithoutCancel(ctx),
				time.Second,
			)

			saved, readErr := p.store.Get(checkCtx, job.ID)
			cancel()

			if readErr == nil && saved.Status == "cancelled" {
				slog.Info(
					"job cancellation confirmed after heartbeat ownership loss",
					append(attrs, "execution_duration", duration.String())...,
				)
				return
			}
		}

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

		if ctx.Err() != nil && !drain {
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

		err := p.failWithReconciliation(
			executionCtx,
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

	err := p.completeWithReconciliation(
		executionCtx,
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

// claimRetryDelay returns a bounded exponential backoff with jitter.
// Jitter prevents multiple workers from retrying simultaneously.
func (p *Pool) claimRetryDelay(attempt int) time.Duration {
	const maxDelay = 10 * time.Second

	delay := p.pollInterval
	if delay <= 0 {
		delay = 500 * time.Millisecond
	}

	if attempt < 1 {
		attempt = 1
	}

	for i := 1; i < attempt; i++ {
		if delay >= maxDelay/2 {
			delay = maxDelay
			break
		}
		delay *= 2
	}

	jittered := time.Duration(
		float64(delay) * (0.5 + mrand.Float64()),
	)

	if jittered > maxDelay {
		return maxDelay
	}

	return jittered
}
