package worker

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	"github.com/dharshini0107/nexus/internal/storage"
)

func TestWorkerCompletesJob(t *testing.T) {
	store := newTestStore(t)

	job := jobs.Job{
		ID:        "success-001",
		Type:      "test",
		Payload:   json.RawMessage(`{"value":10}`),
		Status:    "queued",
		CreatedAt: time.Now().UTC(),
	}

	if err := store.Create(context.Background(), job); err != nil {
		t.Fatal(err)
	}

	pool := NewPool(store, 2)

	pool.Register("test", func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		return json.RawMessage(`{"answer":42}`), nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go pool.Run(ctx)

	got := waitForStatus(t, store, job.ID, "completed")

	if string(got.Result) != `{"answer":42}` {
		t.Fatalf("unexpected result: %s", got.Result)
	}
}

func TestWorkerMarksFailedJob(t *testing.T) {
	store := newTestStore(t)

	job := jobs.Job{
		ID:          "failure-001",
		Type:        "test",
		Payload:     json.RawMessage(`{}`),
		Status:      "queued",
		CreatedAt:   time.Now().UTC(),
		MaxAttempts: 1,
	}

	if err := store.Create(context.Background(), job); err != nil {
		t.Fatal(err)
	}

	pool := NewPool(store, 2)

	pool.Register("test", func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		return nil, errors.New("simulated execution failure")
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go pool.Run(ctx)

	got := waitForStatus(t, store, job.ID, "dead")

	if got.Error != "simulated execution failure" {
		t.Fatalf("unexpected error: %s", got.Error)
	}
}

func newTestStore(t *testing.T) *storage.SQLiteStore {
	t.Helper()

	store, err := storage.OpenSQLite(
		filepath.Join(t.TempDir(), "nexus.db"),
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		store.Close()
	})

	return store
}

func waitForStatus(
	t *testing.T,
	store *storage.SQLiteStore,
	id string,
	expected string,
) jobs.Job {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		job, err := store.Get(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}

		if job.Status == expected {
			return job
		}

		time.Sleep(20 * time.Millisecond)
	}

	job, _ := store.Get(context.Background(), id)

	t.Fatalf("expected status %s, got %s", expected, job.Status)
	return jobs.Job{}
}
func TestPoolRunReturnsAfterContextCancellation(t *testing.T) {
	store := newTestStore(t)

	job := jobs.Job{
		ID:          "shutdown-001",
		Type:        "shutdown-test",
		Payload:     json.RawMessage(`{}`),
		Status:      "queued",
		CreatedAt:   time.Now().UTC(),
		ScheduledAt: time.Now().UTC(),
	}

	if err := store.Create(context.Background(), job); err != nil {
		t.Fatal(err)
	}

	pool := NewPool(store, 1)

	handlerStarted := make(chan struct{})

	pool.Register("shutdown-test", func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		close(handlerStarted)
		<-ctx.Done()
		return nil, ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	workerDone := make(chan struct{})

	go func() {
		pool.Run(ctx)
		close(workerDone)
	}()

	select {
	case <-handlerStarted:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("worker did not start the handler")
	}

	cancel()

	select {
	case <-workerDone:
		// Expected: cooperative handler exited and pool stopped.
	case <-time.After(3 * time.Second):
		t.Fatal("worker pool did not stop after context cancellation")
	}
}

func TestPoolRunWithDrainFinishesActiveJob(t *testing.T) {
	store := newTestStore(t)
	job := jobs.Job{ID: "drain-001", Type: "drain-test", Payload: json.RawMessage(`{}`), Status: "queued", CreatedAt: time.Now().UTC(), ScheduledAt: time.Now().UTC()}
	if err := store.Create(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	pool := NewPool(store, 1)
	pool.pollInterval = 5 * time.Millisecond
	started := make(chan struct{})
	release := make(chan struct{})
	pool.Register("drain-test", func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
		close(started)
		select {
		case <-release:
			return json.RawMessage(`{"drained":true}`), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { pool.RunWithDrain(ctx); close(done) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("handler did not start")
	}
	cancel()
	select {
	case <-done:
		t.Fatal("pool stopped before active job drained")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("pool did not stop after active job finished")
	}
	saved, err := store.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Status != "completed" {
		t.Fatalf("status = %s, want completed", saved.Status)
	}
}
