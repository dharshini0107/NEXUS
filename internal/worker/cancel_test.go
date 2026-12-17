package worker

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	"github.com/dharshini0107/nexus/internal/storage"
)

func TestWorkerStopsCancelledJob(t *testing.T) {
	store, err := storage.OpenSQLite(
		filepath.Join(t.TempDir(), "cancel.db"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	job := jobs.Job{
		ID:          "worker-cancel-test",
		Type:        "test",
		Payload:     json.RawMessage(`{}`),
		Status:      "queued",
		CreatedAt:   time.Now().UTC(),
		ScheduledAt: time.Now().UTC(),
	}

	if err := store.Create(context.Background(), job); err != nil {
		t.Fatal(err)
	}

	pool := NewPool(store, 1)
	pool.heartbeatInterval = 20 * time.Millisecond

	started := make(chan struct{})
	stopped := make(chan struct{})

	pool.Register("test", func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		close(started)
		<-ctx.Done()
		close(stopped)
		return nil, ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go pool.Run(ctx)

	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not start job")
	}

	if err := store.Cancel(context.Background(), job.ID); err != nil {
		t.Fatalf("could not cancel running job: %v", err)
	}

	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not stop cancelled handler")
	}

	saved, err := store.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatal(err)
	}

	if saved.Status != "cancelled" {
		t.Fatalf("expected cancelled, got %s", saved.Status)
	}
}

func TestInterruptedJobIsRecoveredAfterWorkerShutdown(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	job := jobs.Job{
		ID:          "shutdown-recovery-001",
		Type:        "shutdown-recovery",
		Payload:     json.RawMessage(`{"task":"recover"}`),
		Status:      "queued",
		CreatedAt:   time.Now().UTC(),
		MaxAttempts: 3,
	}

	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	firstPool := NewPool(store, 1)
	firstPool.pollInterval = 10 * time.Millisecond
	firstPool.leaseDuration = 150 * time.Millisecond
	firstPool.heartbeatInterval = 50 * time.Millisecond

	firstStarted := make(chan struct{})

	firstPool.Register("shutdown-recovery", func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		close(firstStarted)
		<-ctx.Done()
		return nil, ctx.Err()
	})

	firstCtx, cancelFirst := context.WithCancel(ctx)
	firstDone := make(chan struct{})

	go func() {
		defer close(firstDone)
		firstPool.Run(firstCtx)
	}()

	select {
	case <-firstStarted:
	case <-time.After(3 * time.Second):
		cancelFirst()
		t.Fatal("first worker did not start the job")
	}

	cancelFirst()

	select {
	case <-firstDone:
	case <-time.After(3 * time.Second):
		t.Fatal("first worker did not shut down")
	}

	interrupted, err := store.Get(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}

	if interrupted.Status != "running" {
		t.Fatalf("expected interrupted job to remain running, got %s", interrupted.Status)
	}
	if interrupted.Attempt != 1 {
		t.Fatalf("expected first attempt, got %d", interrupted.Attempt)
	}

	remaining := time.Until(time.UnixMilli(interrupted.LeaseUntil))
	if remaining > 0 {
		time.Sleep(remaining + 50*time.Millisecond)
	}

	secondPool := NewPool(store, 1)
	secondPool.pollInterval = 10 * time.Millisecond
	secondPool.leaseDuration = 2 * time.Second
	secondPool.heartbeatInterval = 500 * time.Millisecond

	secondPool.Register("shutdown-recovery", func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		return json.RawMessage(`{"recovered":true}`), nil
	})

	secondCtx, cancelSecond := context.WithCancel(ctx)
	secondDone := make(chan struct{})

	go func() {
		defer close(secondDone)
		secondPool.Run(secondCtx)
	}()

	recovered := waitForStatus(t, store, job.ID, "completed")
	cancelSecond()

	select {
	case <-secondDone:
	case <-time.After(3 * time.Second):
		t.Fatal("recovery worker did not shut down")
	}

	if recovered.Attempt != 2 {
		t.Fatalf("expected recovery attempt 2, got %d", recovered.Attempt)
	}
	if recovered.FencingToken <= interrupted.FencingToken {
		t.Fatalf(
			"expected higher fencing token after recovery: old=%d new=%d",
			interrupted.FencingToken,
			recovered.FencingToken,
		)
	}
	if string(recovered.Result) != `{"recovered":true}` {
		t.Fatalf("unexpected recovered result: %s", recovered.Result)
	}
}
