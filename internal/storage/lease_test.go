package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

func TestExpiredLeaseCanBeReclaimed(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "lease.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()

	job := jobs.Job{
		ID: "lease-1", Type: "test",
		Payload: []byte(`{}`), Status: "queued",
		CreatedAt: time.Now(),
	}
	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	first, err := store.ClaimNext(ctx, "worker-A", 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(100 * time.Millisecond)

	second, err := store.ClaimNext(ctx, "worker-B", time.Second)
	if err != nil {
		t.Fatal(err)
	}

	if second.ID != first.ID {
		t.Fatal("expected the same job to be reclaimed")
	}
	if second.FencingToken <= first.FencingToken {
		t.Fatal("fencing token did not increase")
	}
}

func TestStaleWorkerCannotComplete(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "stale.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()

	job := jobs.Job{
		ID: "stale-1", Type: "test",
		Payload: []byte(`{}`), Status: "queued",
		CreatedAt: time.Now(),
	}
	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	first, err := store.ClaimNext(ctx, "worker-A", 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(100 * time.Millisecond)

	second, err := store.ClaimNext(ctx, "worker-B", time.Second)
	if err != nil {
		t.Fatal(err)
	}

	err = store.Complete(
		ctx, second.ID, "worker-A", first.FencingToken, []byte(`{"ok":true}`),
	)
	if !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("expected ownership loss, got %v", err)
	}
}

func TestHeartbeatRenewsLease(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "heartbeat.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()

	job := jobs.Job{
		ID: "heartbeat-1", Type: "test",
		Payload: []byte(`{}`), Status: "queued",
		CreatedAt: time.Now(),
	}
	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	claimed, err := store.ClaimNext(ctx, "worker-A", time.Second)
	if err != nil {
		t.Fatal(err)
	}

	oldLease := claimed.LeaseUntil

	if err := store.Heartbeat(
		ctx, claimed.ID, "worker-A", claimed.FencingToken, 5*time.Second,
	); err != nil {
		t.Fatal(err)
	}

	updated, err := store.Get(ctx, claimed.ID)
	if err != nil {
		t.Fatal(err)
	}

	if updated.LeaseUntil <= oldLease {
		t.Fatal("heartbeat did not extend lease")
	}
}

func TestExpiredLeaseAtMaxAttemptsMovesJobToDead(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "exhausted-lease.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()
	job := jobs.Job{
		ID:          "exhausted-lease-001",
		Type:        "test",
		Payload:     []byte(`{}`),
		Status:      "queued",
		CreatedAt:   time.Now().UTC(),
		MaxAttempts: 1,
	}

	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	first, err := store.ClaimNext(ctx, "crashed-worker", 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(time.Until(time.UnixMilli(first.LeaseUntil)) + 50*time.Millisecond)

	_, err = store.ClaimNext(ctx, "recovery-worker", time.Second)
	if !errors.Is(err, ErrNoJobs) {
		t.Fatalf("expected ErrNoJobs after exhausting attempts, got %v", err)
	}

	saved, err := store.Get(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}

	if saved.Status != "dead" {
		t.Fatalf("expected dead after lease expiry, got %s", saved.Status)
	}
	if saved.Attempt != 1 {
		t.Fatalf("expected 1 attempt, got %d", saved.Attempt)
	}
	if saved.LeaseUntil != 0 {
		t.Fatalf("expected cleared lease, got %d", saved.LeaseUntil)
	}
	if saved.WorkerID != "" {
		t.Fatalf("expected cleared worker ID, got %q", saved.WorkerID)
	}
}
