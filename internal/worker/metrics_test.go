package worker

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dharshini0107/nexus/internal/storage"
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
	store, err := storage.OpenSQLite(
		filepath.Join(t.TempDir(), "metrics.db"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	pool := NewPool(store, 3)
	pool.metrics.jobsClaimed.Store(7)
	pool.metrics.jobsCompleted.Store(5)

	req := httptest.NewRequest("GET", "/metrics", nil)
	recorder := httptest.NewRecorder()

	pool.MetricsHandler().ServeHTTP(recorder, req)

	if recorder.Code != 200 {
		t.Fatalf("expected status 200, got %d", recorder.Code)
	}

	body := recorder.Body.String()
	if !strings.Contains(body, "nexus_queue_metrics_available 1") {
		t.Error("expected queue metrics availability to be 1")
	}

	expected := []string{
		"nexus_jobs_claimed_total 7",
		"nexus_jobs_completed_total 5",
		"nexus_active_workers 0",
		"nexus_active_jobs 0",
		"nexus_job_execution_duration_seconds_count 0",
		"nexus_queue_jobs 0",
		"nexus_running_jobs 0",
		"nexus_completed_jobs 0",
		"nexus_dead_jobs 0",
		"nexus_cancelled_jobs 0",
		"nexus_oldest_queued_wait_seconds 0.000",
	}

	for _, value := range expected {
		if !strings.Contains(body, value) {
			t.Errorf("metrics response missing %q", value)
		}
	}
}

func TestMetricsHandlerSurvivesStorageFailure(t *testing.T) {
	store, err := storage.OpenSQLite(
		filepath.Join(t.TempDir(), "metrics-outage.db"),
	)
	if err != nil {
		t.Fatal(err)
	}

	pool := NewPool(store, 1)
	pool.metrics.jobsClaimed.Store(17)

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest("GET", "/metrics", nil)
	recorder := httptest.NewRecorder()

	pool.MetricsHandler().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200 during storage failure, got %d",
			recorder.Code)
	}

	body := recorder.Body.String()

	expected := []string{
		"nexus_queue_metrics_available 0",
		"nexus_jobs_claimed_total 17",
		"nexus_active_workers 0",
	}

	for _, value := range expected {
		if !strings.Contains(body, value) {
			t.Errorf("metrics response missing %q", value)
		}
	}

	if strings.Contains(body, "nexus_queue_jobs ") {
		t.Error("queue metrics must not be emitted when storage is unavailable")
	}
}
