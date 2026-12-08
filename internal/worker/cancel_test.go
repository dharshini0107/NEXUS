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
