package storage

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

func TestPurgeTerminalBeforeDeletesOnlyOldTerminalJobs(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "lifecycle.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Now().UTC()
	old := now.Add(-48 * time.Hour).Format(time.RFC3339Nano)
	for _, row := range []struct {
		id, status, created string
		terminal            any
	}{
		{"old-completed", "completed", old, old},
		{"old-dead", "dead", old, old},
		{"old-cancelled", "cancelled", old, old},
		{"old-queued", "queued", old, nil},
	} {
		_, err := store.db.Exec(`
        INSERT INTO jobs
        (id, type, payload, status, created_at, terminal_at, attempt, max_attempts, scheduled_at)
        VALUES (?, 'test', '{}', ?, ?, ?, 0, 3, ?)
    `, row.id, row.status, row.created, row.terminal, now.UnixMilli())
		if err != nil {
			t.Fatal(err)
		}
	}
	n, err := store.PurgeTerminalBefore(context.Background(), now.Add(-24*time.Hour), 2)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("deleted %d rows, want bounded batch of 2", n)
	}
	var remaining int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM jobs`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 2 {
		t.Fatalf("remaining rows = %d, want 2", remaining)
	}
	n, err = store.PurgeTerminalBefore(context.Background(), now.Add(-24*time.Hour), 10)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("second cleanup deleted %d rows, want 1", n)
	}
}

func TestQueueCapacityRejectsNewJobs(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "capacity.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.SetMaxQueued(1)
	first := jobs.Job{ID: "capacity-first", Type: "test", Payload: []byte(`{}`), Status: "queued", MaxAttempts: 3}
	if err := store.Create(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	if err := store.Create(context.Background(), jobs.Job{ID: "capacity-second", Type: "test", Payload: []byte(`{}`), Status: "queued", MaxAttempts: 3}); err != ErrQueueFull {
		t.Fatalf("second create error = %v, want ErrQueueFull", err)
	}
}

func TestListDeadPageUsesStableCursor(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "dead-page.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	created := time.Now().UTC().Format(time.RFC3339Nano)
	for _, id := range []string{"dead-a", "dead-b", "dead-c"} {
		if _, err := store.db.Exec(`INSERT INTO jobs (id,type,payload,status,created_at,attempt,max_attempts,scheduled_at) VALUES (?, 'test', '{}', 'dead', ?, 1, 1, ?)`, id, created, time.Now().UnixMilli()); err != nil {
			t.Fatal(err)
		}
	}
	first, err := store.ListDeadPage(context.Background(), 2, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 2 {
		t.Fatalf("first page length = %d, want 2", len(first))
	}
	before := first[len(first)-1].CreatedAt
	second, err := store.ListDeadPage(context.Background(), 2, &before, first[len(first)-1].ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 1 {
		t.Fatalf("second page length = %d, want 1", len(second))
	}
	if second[0].ID == first[0].ID || second[0].ID == first[1].ID {
		t.Fatal("cursor repeated an item from the first page")
	}
}

func TestPayloadLimitAppliesAtStorageBoundary(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "payload-limit.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.SetMaxPayloadBytes(4)
	job := jobs.Job{ID: "payload-too-large", Type: "test", Payload: []byte(`{"x":1}`), Status: "queued", MaxAttempts: 3}
	if err := store.Create(context.Background(), job); err != ErrPayloadTooLarge {
		t.Fatalf("create error = %v, want ErrPayloadTooLarge", err)
	}
}

func TestRetentionUsesTerminalTransitionTime(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "terminal-time.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	oldCreated := now.Add(-90 * 24 * time.Hour).Format(time.RFC3339Nano)
	recentTerminal := now.Add(-time.Hour).Format(time.RFC3339Nano)
	_, err = store.db.Exec(`INSERT INTO jobs (id,type,payload,status,created_at,terminal_at,attempt,max_attempts,scheduled_at) VALUES (?, 'test', '{}', 'completed', ?, ?, 1, 3, ?)`, "old-created-recently-completed", oldCreated, recentTerminal, now.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := store.PurgeTerminalBefore(ctx, now.Add(-30*24*time.Hour), 100)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 0 {
		t.Fatalf("deleted %d recently completed job(s), want 0", deleted)
	}
	var terminalAt string
	if err := store.db.QueryRow(`SELECT terminal_at FROM jobs WHERE id = ?`, "old-created-recently-completed").Scan(&terminalAt); err != nil {
		t.Fatal(err)
	}
	if terminalAt != recentTerminal {
		t.Fatalf("terminal_at = %q, want %q", terminalAt, recentTerminal)
	}
	_, err = store.db.Exec(`UPDATE jobs SET terminal_at = ? WHERE id = ?`, now.Add(-60*24*time.Hour).Format(time.RFC3339Nano), "old-created-recently-completed")
	if err != nil {
		t.Fatal(err)
	}
	deleted, err = store.PurgeTerminalBefore(ctx, now.Add(-30*24*time.Hour), 100)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Fatalf("deleted %d expired terminal job(s), want 1", deleted)
	}
}

func TestLegacyTerminalRowsWithoutTerminalAtAreRetained(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "legacy-terminal.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Now().UTC()
	_, err = store.db.Exec(`INSERT INTO jobs (id,type,payload,status,created_at,attempt,max_attempts,scheduled_at) VALUES (?, 'test', '{}', 'completed', ?, 1, 3, ?)`, "legacy-terminal", now.Add(-90*24*time.Hour).Format(time.RFC3339Nano), now.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := store.PurgeTerminalBefore(context.Background(), now.Add(-30*24*time.Hour), 100)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 0 {
		t.Fatalf("deleted %d legacy terminal job(s), want 0", deleted)
	}
}

func TestCompleteRecordsTerminalTransitionTime(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "complete-terminal-time.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := context.Background()
	job := jobs.Job{ID: "complete-terminal-time", Type: "test", Payload: []byte(`{}`), Status: "queued", MaxAttempts: 2}
	if err := store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}
	claimed, err := store.ClaimNext(ctx, "terminal-time-worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Complete(ctx, claimed.ID, claimed.WorkerID, claimed.FencingToken, []byte(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	completed, err := store.Get(ctx, claimed.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != "completed" {
		t.Fatalf("status = %q, want completed", completed.Status)
	}
	if completed.TerminalAt.IsZero() {
		t.Fatal("terminal_at was not recorded on completion")
	}
}
