package worker

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	"github.com/dharshini0107/nexus/internal/storage"
)

// flakyClaimStore simulates temporary database failures.
// All operations other than ClaimNext use the underlying store.
type flakyClaimStore struct {
	storage.JobStore

	mu                sync.Mutex
	failuresRemaining int
}

func (s *flakyClaimStore) ClaimNext(
	ctx context.Context,
	workerID string,
	leaseDuration time.Duration,
) (jobs.Job, error) {
	s.mu.Lock()

	if s.failuresRemaining > 0 {
		s.failuresRemaining--
		s.mu.Unlock()

		return jobs.Job{}, errors.New("simulated temporary database outage")
	}

	s.mu.Unlock()

	return s.JobStore.ClaimNext(ctx, workerID, leaseDuration)
}

func TestWorkerRecoversAfterTemporaryDatabaseFailures(t *testing.T) {
	baseStore, err := storage.OpenSQLite(
		filepath.Join(t.TempDir(), "resilience.db"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer baseStore.Close()

	job := jobs.Job{
		ID:          "resilience-recovery-001",
		Type:        "test",
		Payload:     json.RawMessage(`{"value":42}`),
		Status:      "queued",
		CreatedAt:   time.Now().UTC(),
		ScheduledAt: time.Now().UTC(),
		MaxAttempts: 3,
	}

	if err := baseStore.Create(context.Background(), job); err != nil {
		t.Fatal(err)
	}

	faultStore := &flakyClaimStore{
		JobStore:          baseStore,
		failuresRemaining: 3,
	}

	pool := NewPool(faultStore, 1)
	pool.pollInterval = 10 * time.Millisecond

	pool.Register("test", func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		return json.RawMessage(`{"recovered":true}`), nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})

	go func() {
		defer close(done)
		pool.Run(ctx)
	}()

	completed := waitForStatus(
		t,
		baseStore,
		job.ID,
		"completed",
	)

	if string(completed.Result) != `{"recovered":true}` {
		t.Fatalf("unexpected result: %s", completed.Result)
	}

	metrics := pool.Metrics()

	if metrics.ClaimErrors < 3 {
		t.Fatalf(
			"expected at least 3 claim errors, got %d",
			metrics.ClaimErrors,
		)
	}

	if metrics.JobsClaimed != 1 {
		t.Fatalf(
			"expected exactly 1 successful claim, got %d",
			metrics.JobsClaimed,
		)
	}

	if metrics.JobsCompleted != 1 {
		t.Fatalf(
			"expected exactly 1 completed job, got %d",
			metrics.JobsCompleted,
		)
	}

	cancel()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("worker pool did not stop after cancellation")
	}
}

func TestClaimRetryDelayIsBounded(t *testing.T) {
	pool := NewPool(nil, 1)
	pool.pollInterval = 100 * time.Millisecond

	for attempt := 1; attempt <= 20; attempt++ {
		delay := pool.claimRetryDelay(attempt)

		if delay <= 0 {
			t.Fatalf("retry delay must be positive: %v", delay)
		}

		if delay > 10*time.Second {
			t.Fatalf("retry delay exceeded maximum: %v", delay)
		}
	}
}
