package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

func TestFailedJobIsRetried(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "retry.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	job := jobs.Job{
		ID:          "retry-1",
		Type:        "test",
		Payload:     []byte(`{}`),
		Status:      "queued",
		CreatedAt:   time.Now(),
		MaxAttempts: 3,
	}
	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	first, err := store.ClaimNext(ctx, "worker-1", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if first.Attempt != 1 {
		t.Fatalf("expected attempt 1, got %d", first.Attempt)
	}

	if err := store.Fail(ctx, first.ID, "worker-1", first.FencingToken, "temporary error"); err != nil {
		t.Fatal(err)
	}

	got, err := store.Get(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "queued" {
		t.Fatalf("expected queued, got %s", got.Status)
	}
	if got.Attempt != 1 {
		t.Fatalf("expected attempt 1, got %d", got.Attempt)
	}
	if got.ScheduledAt.Before(time.Now()) {
		t.Fatal("retry should be scheduled in the future")
	}
}

func TestJobFailsAfterMaxAttempts(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "max-retry.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	job := jobs.Job{
		ID:          "retry-max",
		Type:        "test",
		Payload:     []byte(`{}`),
		Status:      "queued",
		CreatedAt:   time.Now(),
		MaxAttempts: 1,
	}
	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	claimed, err := store.ClaimNext(ctx, "worker-1", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Fail(ctx, claimed.ID, "worker-1", claimed.FencingToken, "permanent error"); err != nil {
		t.Fatal(err)
	}

	got, err := store.Get(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "failed" {
		t.Fatalf("expected failed, got %s", got.Status)
	}

	_, err = store.ClaimNext(ctx, "worker-2", 5*time.Second)
	if !errors.Is(err, ErrNoJobs) {
		t.Fatalf("expected ErrNoJobs, got %v", err)
	}
}
