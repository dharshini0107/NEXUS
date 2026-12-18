package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

func TestPublicJobsDoNotExposePrivateJobFields(t *testing.T) {
	server := newTestServer(t)

	job := jobs.Job{
		ID:           "public-demo-job",
		Type:         "report_generation",
		Payload:      json.RawMessage(`{"secret":"private-payload"}`),
		Result:       json.RawMessage(`{"secret":"private-result"}`),
		Status:       "completed",
		Error:        "private-error",
		WorkerID:     "private-worker",
		FencingToken: 987654,
		Attempt:      1,
		MaxAttempts:  3,
		CreatedAt:    time.Now().UTC(),
		ScheduledAt:  time.Now().UTC(),
	}

	if err := server.store.Create(context.Background(), job); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/v1/public/jobs", nil)
	rec := httptest.NewRecorder()

	server.publicJobs(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	body := rec.Body.String()

	for _, forbidden := range []string{
		"private-payload",
		"private-result",
		"private-error",
		"private-worker",
		"fencing_token",
		"worker_id",
		"payload",
		"result",
	} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("public response leaked %q: %s", forbidden, body)
		}
	}

	if !strings.Contains(body, "public-demo-job") {
		t.Fatalf("expected public job ID in response: %s", body)
	}
}

func TestPublicOverviewReturnsAggregateStats(t *testing.T) {
	server := newTestServer(t)

	req := httptest.NewRequest(http.MethodGet, "/v1/public/overview", nil)
	rec := httptest.NewRecorder()

	server.publicOverview(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var response struct {
		Stats map[string]any `json:"stats"`
	}

	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}

	for _, key := range []string{
		"total", "queued", "running", "completed", "dead", "cancelled",
	} {
		if _, ok := response.Stats[key]; !ok {
			t.Errorf("missing public statistic %q", key)
		}
	}
}
func TestToPublicJobOmitsZeroOptionalTimes(t *testing.T) {
	job := jobs.Job{
		ID:          "timestamp-test",
		Type:        "report_generation",
		Status:      "completed",
		CreatedAt:   time.Now().UTC(),
		Attempt:     0,
		MaxAttempts: 3,
	}

	result := toPublicJob(job)

	body, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}

	output := string(body)

	if strings.Contains(output, "terminal_at") {
		t.Errorf("zero terminal_at should be omitted: %s", output)
	}

	if strings.Contains(output, "scheduled_at") {
		t.Errorf("zero scheduled_at should be omitted: %s", output)
	}

	if result.Attempt != 0 {
		t.Errorf("expected attempt 0, got %d", result.Attempt)
	}
}
