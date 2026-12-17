package storage

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

func TestQueueStats(t *testing.T) {
	ctx := context.Background()

	store, err := OpenSQLite(filepath.Join(t.TempDir(), "queue-metrics.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC()

	testJobs := []jobs.Job{
		{
			ID:          "queued-due",
			Type:        "test",
			Payload:     []byte(`{}`),
			Status:      "queued",
			ScheduledAt: now.Add(-10 * time.Second),
		},
		{
			ID:          "queued-future",
			Type:        "test",
			Payload:     []byte(`{}`),
			Status:      "queued",
			ScheduledAt: now.Add(1 * time.Hour),
		},
		{
			ID:          "running",
			Type:        "test",
			Payload:     []byte(`{}`),
			Status:      "running",
			ScheduledAt: now,
		},
		{
			ID:          "completed",
			Type:        "test",
			Payload:     []byte(`{}`),
			Status:      "completed",
			ScheduledAt: now,
		},
		{
			ID:          "dead",
			Type:        "test",
			Payload:     []byte(`{}`),
			Status:      "dead",
			ScheduledAt: now,
		},
		{
			ID:          "cancelled",
			Type:        "test",
			Payload:     []byte(`{}`),
			Status:      "cancelled",
			ScheduledAt: now,
		},
	}

	for _, job := range testJobs {
		if err := store.Create(ctx, job); err != nil {
			t.Fatalf("create job %s: %v", job.ID, err)
		}
	}

	stats, err := store.QueueStats(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if stats.Queued != 2 {
		t.Errorf("expected 2 queued jobs, got %d", stats.Queued)
	}
	if stats.Running != 1 {
		t.Errorf("expected 1 running job, got %d", stats.Running)
	}
	if stats.Completed != 1 {
		t.Errorf("expected 1 completed job, got %d", stats.Completed)
	}
	if stats.Dead != 1 {
		t.Errorf("expected 1 dead job, got %d", stats.Dead)
	}
	if stats.Cancelled != 1 {
		t.Errorf("expected 1 cancelled job, got %d", stats.Cancelled)
	}

	if stats.OldestQueuedWaitSeconds < 9 ||
		stats.OldestQueuedWaitSeconds > 12 {
		t.Errorf(
			"expected oldest due queued wait around 10 seconds, got %.3f",
			stats.OldestQueuedWaitSeconds,
		)
	}
}
