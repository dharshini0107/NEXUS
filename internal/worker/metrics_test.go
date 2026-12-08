package worker

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsSnapshot(t *testing.T) {
	pool := &Pool{}

	pool.metrics.activeWorkers.Store(3)
	pool.metrics.activeJobs.Store(2)
	pool.metrics.jobsClaimed.Store(20)
	pool.metrics.jobsCompleted.Store(15)
	pool.metrics.handlerErrors.Store(2)
	pool.metrics.failuresRecorded.Store(2)

	got := pool.Metrics()

	if got.ActiveWorkers != 3 {
		t.Fatalf("expected 3 active workers, got %d", got.ActiveWorkers)
	}
	if got.ActiveJobs != 2 {
		t.Fatalf("expected 2 active jobs, got %d", got.ActiveJobs)
	}
	if got.JobsClaimed != 20 {
		t.Fatalf("expected 20 claimed jobs, got %d", got.JobsClaimed)
	}
	if got.JobsCompleted != 15 {
		t.Fatalf("expected 15 completed jobs, got %d", got.JobsCompleted)
	}
	if got.HandlerErrors != 2 {
		t.Fatalf("expected 2 handler errors, got %d", got.HandlerErrors)
	}
	if got.FailuresRecorded != 2 {
		t.Fatalf("expected 2 recorded failures, got %d", got.FailuresRecorded)
	}
}

func TestMetricsHandler(t *testing.T) {
	pool := &Pool{}
	pool.metrics.jobsClaimed.Store(7)
	pool.metrics.jobsCompleted.Store(5)

	req := httptest.NewRequest("GET", "/metrics", nil)
	recorder := httptest.NewRecorder()

	pool.MetricsHandler().ServeHTTP(recorder, req)

	if recorder.Code != 200 {
		t.Fatalf("expected status 200, got %d", recorder.Code)
	}

	body := recorder.Body.String()

	expected := []string{
		"nexus_jobs_claimed_total 7",
		"nexus_jobs_completed_total 5",
		"nexus_active_workers 0",
		"nexus_active_jobs 0",
		"nexus_job_execution_duration_seconds_count 0",
	}

	for _, value := range expected {
		if !strings.Contains(body, value) {
			t.Errorf("metrics response missing %q", value)
		}
	}
}
