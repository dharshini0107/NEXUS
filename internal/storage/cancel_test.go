package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

func TestCancelQueuedJob(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()

	job := jobs.Job{
		ID:          "cancel-queued",
		Type:        "report_generation",
		Payload:     []byte(`{}`),
		Status:      "queued",
		ScheduledAt: time.Now().UTC().Add(time.Hour),
	}

	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	if err := store.Cancel(ctx, job.ID); err != nil {
		t.Fatalf("expected cancellation to succeed: %v", err)
	}

	saved, err := store.Get(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}

	if saved.Status != "cancelled" {
		t.Fatalf("expected cancelled, got %s", saved.Status)
	}
}

func TestCancelRunningJob(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()

	job := jobs.Job{
		ID:          "cancel-running",
		Type:        "report_generation",
		Payload:     []byte(`{}`),
		Status:      "queued",
		ScheduledAt: time.Now().UTC(),
	}

	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	claimed, err := store.ClaimNext(ctx, "worker-1", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Cancel(ctx, job.ID); err != nil {
		t.Fatalf("expected running job cancellation: %v", err)
	}

	saved, err := store.Get(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}

	if saved.Status != "cancelled" {
		t.Fatalf("expected cancelled, got %s", saved.Status)
	}

	err = store.Complete(ctx, job.ID, "worker-1",
		claimed.FencingToken, []byte(`{}`))

	if !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("expected ErrOwnershipLost, got %v", err)
	}
}

func TestCancelMissingJob(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	err = store.Cancel(context.Background(), "does-not-exist")

	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}
