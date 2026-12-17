package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

func TestFencingTokenRejectsPreviousAttemptSameWorkerID(t *testing.T) {
	ctx := context.Background()

	store, err := OpenSQLite(filepath.Join(t.TempDir(), "fencing.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	job := jobs.Job{
		ID:          "fencing-test",
		Type:        "test",
		Payload:     []byte(`{}`),
		Status:      "queued",
		MaxAttempts: 3,
		CreatedAt:   time.Now().UTC(),
		ScheduledAt: time.Now().UTC(),
	}

	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	// First execution by worker-A.
	first, err := store.ClaimNext(ctx, "worker-A", 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate worker-A becoming unavailable until its lease expires.
	time.Sleep(150 * time.Millisecond)

	// The same worker ID reclaims the job with a new fencing token.
	second, err := store.ClaimNext(ctx, "worker-A", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	if second.FencingToken <= first.FencingToken {
		t.Fatalf(
			"expected a higher fencing token: old=%d new=%d",
			first.FencingToken,
			second.FencingToken,
		)
	}

	// The old execution must not renew the new execution's lease.
	err = store.Heartbeat(
		ctx, job.ID, "worker-A", first.FencingToken, 5*time.Second,
	)
	if !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("expected stale heartbeat rejection, got %v", err)
	}

	// The old execution must not complete the job.
	err = store.Complete(
		ctx, job.ID, "worker-A", first.FencingToken,
		[]byte(`{"source":"stale-worker"}`),
	)
	if !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("expected stale completion rejection, got %v", err)
	}

	// The old execution must not fail the new execution.
	err = store.Fail(
		ctx, job.ID, "worker-A", first.FencingToken,
		"stale worker failure",
	)
	if !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("expected stale failure rejection, got %v", err)
	}

	// Verify the current execution still owns the job.
	saved, err := store.Get(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}

	if saved.Status != "running" {
		t.Fatalf("expected running, got %s", saved.Status)
	}

	if saved.FencingToken != second.FencingToken {
		t.Fatalf(
			"expected token %d, got %d",
			second.FencingToken,
			saved.FencingToken,
		)
	}

	// The current execution must still be able to complete it.
	if err := store.Complete(
		ctx, job.ID, "worker-A", second.FencingToken,
		[]byte(`{"source":"current-worker"}`),
	); err != nil {
		t.Fatalf("current worker could not complete job: %v", err)
	}

	saved, err = store.Get(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}

	if saved.Status != "completed" {
		t.Fatalf("expected completed, got %s", saved.Status)
	}
}
