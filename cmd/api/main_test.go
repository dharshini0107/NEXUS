package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	"github.com/dharshini0107/nexus/internal/storage"
)

func newTestServer(t *testing.T) *Server {
	t.Helper()

	store, err := storage.OpenSQLite(
		filepath.Join(t.TempDir(), "test.db"),
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		store.Close()
	})

	return &Server{store: store}
}

func TestCreateJobWithScheduledTime(t *testing.T) {
	server := newTestServer(t)

	runAt := time.Now().UTC().Add(time.Hour).Truncate(time.Second)

	body, _ := json.Marshal(map[string]any{
		"type":    "report_generation",
		"payload": map[string]string{"report_id": "RPT-101"},
		"run_at":  runAt.Format(time.RFC3339),
	})

	req := httptest.NewRequest(
		http.MethodPost, "/v1/jobs", bytes.NewReader(body),
	)
	rec := httptest.NewRecorder()

	server.createJob(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rec.Code, rec.Body.String())
	}

	var response struct {
		ID          string    `json:"id"`
		ScheduledAt time.Time `json:"scheduled_at"`
	}

	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}

	if response.ID == "" {
		t.Fatal("expected generated job ID")
	}

	if !response.ScheduledAt.Equal(runAt) {
		t.Fatalf("expected scheduled time %v, got %v",
			runAt, response.ScheduledAt)
	}

	saved, err := server.store.Get(context.Background(), response.ID)
	if err != nil {
		t.Fatal(err)
	}

	if !saved.ScheduledAt.Equal(runAt) {
		t.Fatalf("scheduled time was not persisted: got %v",
			saved.ScheduledAt)
	}
}

func TestCreateJobRejectsPastSchedule(t *testing.T) {
	server := newTestServer(t)

	body := []byte(`{
		"type": "report_generation",
		"payload": {"report_id": "RPT-102"},
		"run_at": "2020-01-01T00:00:00Z"
	}`)

	req := httptest.NewRequest(
		http.MethodPost, "/v1/jobs", bytes.NewReader(body),
	)
	rec := httptest.NewRecorder()

	server.createJob(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestCreateJobRejectsMultipleJSONValues(t *testing.T) {
	server := newTestServer(t)

	body := []byte(`{"type":"report_generation","payload":{}} {}`)

	req := httptest.NewRequest(
		http.MethodPost, "/v1/jobs", bytes.NewReader(body),
	)
	rec := httptest.NewRecorder()

	server.createJob(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}
func TestCancelJobAPI(t *testing.T) {
	server := newTestServer(t)

	job := jobs.Job{
		ID:          "api-cancel-test",
		Type:        "report_generation",
		Payload:     []byte(`{}`),
		Status:      "queued",
		ScheduledAt: time.Now().UTC(),
	}

	if err := server.store.Create(context.Background(), job); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodDelete,
		"/v1/jobs/"+job.ID, nil)
	req.SetPathValue("id", job.ID)

	rec := httptest.NewRecorder()
	server.cancelJob(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	saved, err := server.store.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatal(err)
	}

	if saved.Status != "cancelled" {
		t.Fatalf("expected cancelled, got %s", saved.Status)
	}
}
