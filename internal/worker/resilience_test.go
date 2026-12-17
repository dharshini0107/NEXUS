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

type ambiguousCompleteStore struct {
	storage.JobStore
}

func (s *ambiguousCompleteStore) Complete(
	ctx context.Context,
	id string,
	workerID string,
	token int64,
	result []byte,
) error {
	err := s.JobStore.Complete(ctx, id, workerID, token, result)
	if err != nil {
		return err
	}

	// Simulate a lost database response after a successful commit.
	return errors.New("simulated connection loss after completion commit")
}

type ambiguousFailStore struct {
	storage.JobStore
}

func (s *ambiguousFailStore) Fail(
	ctx context.Context,
	id string,
	workerID string,
	token int64,
	reason string,
) error {
	err := s.JobStore.Fail(ctx, id, workerID, token, reason)
	if err != nil {
		return err
	}

	return errors.New("simulated connection loss after failure commit")
}

func TestWorkerReconcilesAmbiguousCompletion(t *testing.T) {
	baseStore := newTestStore(t)

	job := jobs.Job{
		ID:          "ambiguous-complete-001",
		Type:        "test",
		Payload:     json.RawMessage(`{}`),
		Status:      "queued",
		CreatedAt:   time.Now().UTC(),
		MaxAttempts: 3,
	}

	if err := baseStore.Create(context.Background(), job); err != nil {
		t.Fatal(err)
	}

	store := &ambiguousCompleteStore{JobStore: baseStore}
	pool := NewPool(store, 1)

	pool.Register("test", func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})

	go func() {
		defer close(done)
		pool.Run(ctx)
	}()

	got := waitForStatus(t, baseStore, job.ID, "completed")

	if string(got.Result) != `{"ok":true}` {
		t.Fatalf("unexpected result: %s", got.Result)
	}

	// The database may show completed before the worker updates
	// its in-memory completion counter.
	deadline := time.Now().Add(2 * time.Second)

	for pool.Metrics().JobsCompleted != 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	if got := pool.Metrics().JobsCompleted; got != 1 {
		t.Fatalf(
			"expected JobsCompleted metric to be 1 after reconciliation, got %d",
			got,
		)
	}
	cancel()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("worker pool did not stop")
	}
}

func TestWorkerReconcilesAmbiguousFailure(t *testing.T) {
	baseStore := newTestStore(t)

	job := jobs.Job{
		ID:          "ambiguous-fail-001",
		Type:        "test",
		Payload:     json.RawMessage(`{}`),
		Status:      "queued",
		CreatedAt:   time.Now().UTC(),
		MaxAttempts: 1,
	}

	if err := baseStore.Create(context.Background(), job); err != nil {
		t.Fatal(err)
	}

	store := &ambiguousFailStore{JobStore: baseStore}
	pool := NewPool(store, 1)

	pool.Register("test", func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		return nil, errors.New("simulated handler failure")
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)
		pool.Run(ctx)
	}()

	got := waitForStatus(t, baseStore, job.ID, "dead")

	if got.Error != "simulated handler failure" {
		t.Fatalf("unexpected persisted error: %s", got.Error)
	}

	if pool.Metrics().FailuresRecorded != 1 {
		t.Fatal("ambiguous failure was not reconciled")
	}

	cancel()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("worker pool did not stop")
	}
}

func TestJSONResultsEqual(t *testing.T) {
	tests := []struct {
		name string
		a    string
		b    string
		want bool
	}{
		{
			name: "same JSON with different whitespace",
			a:    `{"ok":true,"count":2}`,
			b:    `{ "count": 2, "ok": true }`,
			want: true,
		},
		{
			name: "different values",
			a:    `{"ok":true}`,
			b:    `{"ok":false}`,
			want: false,
		},
		{
			name: "trailing garbage",
			a:    `{"ok":true} garbage`,
			b:    `{"ok":true}`,
			want: false,
		},
		{
			name: "multiple JSON values",
			a:    `{"ok":true} {"ok":false}`,
			b:    `{"ok":true}`,
			want: false,
		},
		{
			name: "invalid JSON",
			a:    `not-json`,
			b:    `{"ok":true}`,
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := jsonResultsEqual([]byte(tt.a), []byte(tt.b))
			if got != tt.want {
				t.Fatalf("jsonResultsEqual() = %v, want %v", got, tt.want)
			}
		})
	}
}
