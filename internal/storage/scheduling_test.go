package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

func TestScheduledJobCannotBeClaimedEarly(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()

	job := jobs.Job{
		ID:          "scheduled-early",
		Type:        "report_generation",
		Payload:     []byte(`{}`),
		Status:      "queued",
		ScheduledAt: time.Now().UTC().Add(2 * time.Hour),
	}

	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	_, err = store.ClaimNext(ctx, "worker-1", 30*time.Second)

	if !errors.Is(err, ErrNoJobs) {
		t.Fatalf("expected ErrNoJobs before scheduled time, got %v", err)
	}
}

func TestScheduledJobCanBeClaimedWhenDue(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()

	job := jobs.Job{
		ID:          "scheduled-due",
		Type:        "report_generation",
		Payload:     []byte(`{}`),
		Status:      "queued",
		ScheduledAt: time.Now().UTC().Add(-time.Second),
	}

	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	claimed, err := store.ClaimNext(ctx, "worker-1", 30*time.Second)
	if err != nil {
		t.Fatalf("expected due job to be claimed, got %v", err)
	}

	if claimed.ID != job.ID {
		t.Fatalf("expected job %s, got %s", job.ID, claimed.ID)
	}
}
