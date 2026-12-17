package storage

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

func TestJobPersistsAfterDatabaseRestart(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "nexus.db")

	// Open the first database connection.
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}

	original := jobs.Job{
		ID:        "test-job-001",
		Type:      "report_generation",
		Payload:   json.RawMessage(`{"report_id":"R001","format":"csv"}`),
		Status:    "queued",
		CreatedAt: time.Now().UTC().Truncate(time.Nanosecond),
	}

	// Insert the job.
	if err := store.Create(ctx, original); err != nil {
		t.Fatalf("failed to create job: %v", err)
	}

	// Close the database.
	if err := store.Close(); err != nil {
		t.Fatalf("failed to close database: %v", err)
	}

	// Reopen the same database.
	store, err = OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("failed to reopen database: %v", err)
	}
	defer store.Close()

	// Retrieve the original job.
	retrieved, err := store.Get(ctx, original.ID)
	if err != nil {
		t.Fatalf("failed to retrieve job after restart: %v", err)
	}

	// Verify persisted data.
	if retrieved.ID != original.ID {
		t.Errorf("ID mismatch: got %s, want %s",
			retrieved.ID, original.ID)
	}

	if retrieved.Type != original.Type {
		t.Errorf("type mismatch: got %s, want %s",
			retrieved.Type, original.Type)
	}

	if string(retrieved.Payload) != string(original.Payload) {
		t.Errorf("payload mismatch: got %s, want %s",
			retrieved.Payload, original.Payload)
	}

	if retrieved.Status != original.Status {
		t.Errorf("status mismatch: got %s, want %s",
			retrieved.Status, original.Status)
	}

	if !retrieved.CreatedAt.Equal(original.CreatedAt) {
		t.Errorf("creation time mismatch")
	}
}
