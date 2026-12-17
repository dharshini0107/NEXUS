package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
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

func createDeadTestJob(t *testing.T, server *Server, id string) {
	t.Helper()

	ctx := context.Background()

	job := jobs.Job{
		ID:          id,
		Type:        "report_generation",
		Payload:     []byte(`{}`),
		Status:      "queued",
		MaxAttempts: 1,
		ScheduledAt: time.Now().UTC(),
	}

	if err := server.store.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	claimed, err := server.store.ClaimNext(
		ctx, "test-worker", 30*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}

	if err := server.store.Fail(
		ctx, claimed.ID, "test-worker",
		claimed.FencingToken, "simulated failure",
	); err != nil {
		t.Fatal(err)
	}
}

func TestListDeadJobsAPI(t *testing.T) {
	server := newTestServer(t)
	createDeadTestJob(t, server, "dead-api-test")

	req := httptest.NewRequest(http.MethodGet, "/v1/jobs/dead", nil)
	rec := httptest.NewRecorder()

	server.listDeadJobs(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var result []jobs.Job
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	if len(result) != 1 || result[0].ID != "dead-api-test" {
		t.Fatalf("unexpected dead jobs: %+v", result)
	}
}

func TestRetryDeadJobAPI(t *testing.T) {
	server := newTestServer(t)
	createDeadTestJob(t, server, "retry-api-test")

	req := httptest.NewRequest(
		http.MethodPost, "/v1/jobs/retry-api-test/retry", nil,
	)
	req.SetPathValue("id", "retry-api-test")

	rec := httptest.NewRecorder()
	server.retryDeadJob(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	saved, err := server.store.Get(context.Background(), "retry-api-test")
	if err != nil {
		t.Fatal(err)
	}

	if saved.Status != "queued" {
		t.Fatalf("expected queued, got %s", saved.Status)
	}

	if saved.Attempt != 0 {
		t.Fatalf("expected attempt 0, got %d", saved.Attempt)
	}

	if saved.Error != "" {
		t.Fatalf("expected cleared error, got %q", saved.Error)
	}
}

func TestRetryQueuedJobReturnsConflict(t *testing.T) {
	server := newTestServer(t)

	job := jobs.Job{
		ID:          "queued-retry-test",
		Type:        "report_generation",
		Payload:     []byte(`{}`),
		Status:      "queued",
		ScheduledAt: time.Now().UTC(),
	}

	if err := server.store.Create(context.Background(), job); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(
		http.MethodPost, "/v1/jobs/queued-retry-test/retry", nil,
	)
	req.SetPathValue("id", job.ID)

	rec := httptest.NewRecorder()
	server.retryDeadJob(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestRetryMissingJobReturnsNotFound(t *testing.T) {
	server := newTestServer(t)

	req := httptest.NewRequest(
		http.MethodPost, "/v1/jobs/missing-job/retry", nil,
	)
	req.SetPathValue("id", "missing-job")

	rec := httptest.NewRecorder()
	server.retryDeadJob(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestCreateJobIdempotencyReplay(t *testing.T) {
	server := newTestServer(t)

	body := []byte(`{
        "type":"report_generation",
        "payload":{"report_id":"IDEM-001"}
    }`)

	create := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(
			http.MethodPost, "/v1/jobs", bytes.NewReader(body),
		)
		req.Header.Set("Idempotency-Key", "test-key-001")

		rec := httptest.NewRecorder()
		server.createJob(rec, req)
		return rec
	}

	first := create()
	if first.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", first.Code, first.Body.String())
	}

	var firstJob jobs.Job
	if err := json.Unmarshal(first.Body.Bytes(), &firstJob); err != nil {
		t.Fatal(err)
	}

	second := create()
	if second.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", second.Code, second.Body.String())
	}

	var secondJob jobs.Job
	if err := json.Unmarshal(second.Body.Bytes(), &secondJob); err != nil {
		t.Fatal(err)
	}

	if firstJob.ID != secondJob.ID {
		t.Fatalf("duplicate jobs created: %s and %s",
			firstJob.ID, secondJob.ID)
	}

	if second.Header().Get("Idempotency-Replayed") != "true" {
		t.Fatal("expected Idempotency-Replayed header")
	}
}

func TestCreateJobIdempotencyConflict(t *testing.T) {
	server := newTestServer(t)

	create := func(reportID string) *httptest.ResponseRecorder {
		body, _ := json.Marshal(map[string]any{
			"type": "report_generation",
			"payload": map[string]string{
				"report_id": reportID,
			},
		})

		req := httptest.NewRequest(
			http.MethodPost, "/v1/jobs", bytes.NewReader(body),
		)
		req.Header.Set("Idempotency-Key", "conflict-key")

		rec := httptest.NewRecorder()
		server.createJob(rec, req)
		return rec
	}

	first := create("RPT-001")
	if first.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", first.Code)
	}

	second := create("RPT-002")
	if second.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d: %s",
			second.Code, second.Body.String())
	}
}

func TestCreateJobIdempotencyReplayAfterScheduleTime(t *testing.T) {
	server := newTestServer(t)

	runAt := time.Now().UTC().Add(200 * time.Millisecond)

	body, err := json.Marshal(map[string]any{
		"type":    "report_generation",
		"payload": map[string]string{"report_id": "SCHEDULED-001"},
		"run_at":  runAt,
	})
	if err != nil {
		t.Fatal(err)
	}

	create := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(
			http.MethodPost, "/v1/jobs", bytes.NewReader(body),
		)
		req.Header.Set("Idempotency-Key", "scheduled-replay-key")

		rec := httptest.NewRecorder()
		server.createJob(rec, req)
		return rec
	}

	first := create()
	if first.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s",
			first.Code, first.Body.String())
	}

	var firstJob jobs.Job
	if err := json.Unmarshal(first.Body.Bytes(), &firstJob); err != nil {
		t.Fatal(err)
	}

	time.Sleep(300 * time.Millisecond)

	second := create()
	if second.Code != http.StatusOK {
		t.Fatalf("expected replay 200, got %d: %s",
			second.Code, second.Body.String())
	}

	var secondJob jobs.Job
	if err := json.Unmarshal(second.Body.Bytes(), &secondJob); err != nil {
		t.Fatal(err)
	}

	if firstJob.ID != secondJob.ID {
		t.Fatalf("replay created a different job: %s != %s",
			firstJob.ID, secondJob.ID)
	}
}

func TestCreateJobConcurrentIdempotency(t *testing.T) {
	server := newTestServer(t)

	const requestCount = 20

	body := []byte(`{
		"type": "report_generation",
		"payload": {"report_id": "CONCURRENT-001"}
	}`)

	type result struct {
		status int
		jobID  string
		header string
		err    error
	}

	results := make(chan result, requestCount)

	var wg sync.WaitGroup

	for i := 0; i < requestCount; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			req := httptest.NewRequest(
				http.MethodPost,
				"/v1/jobs",
				bytes.NewReader(body),
			)
			req.Header.Set("Idempotency-Key", "concurrent-key-001")

			rec := httptest.NewRecorder()
			server.createJob(rec, req)

			var job jobs.Job
			err := json.Unmarshal(rec.Body.Bytes(), &job)

			results <- result{
				status: rec.Code,
				jobID:  job.ID,
				header: rec.Header().Get("Idempotency-Replayed"),
				err:    err,
			}
		}()
	}

	wg.Wait()
	close(results)

	createdCount := 0
	replayedCount := 0
	var originalID string

	for res := range results {
		if res.err != nil {
			t.Fatalf("invalid response JSON: %v", res.err)
		}

		if res.jobID == "" {
			t.Fatal("response contained an empty job ID")
		}

		if originalID == "" {
			originalID = res.jobID
		} else if res.jobID != originalID {
			t.Fatalf(
				"duplicate jobs detected: %s and %s",
				originalID,
				res.jobID,
			)
		}

		switch res.status {
		case http.StatusCreated:
			createdCount++

		case http.StatusOK:
			replayedCount++
			if res.header != "true" {
				t.Fatal("replayed response missing Idempotency-Replayed header")
			}

		default:
			t.Fatalf("unexpected HTTP status: %d", res.status)
		}
	}

	if createdCount != 1 {
		t.Fatalf("expected exactly 1 creation, got %d", createdCount)
	}

	if replayedCount != requestCount-1 {
		t.Fatalf(
			"expected %d replays, got %d",
			requestCount-1,
			replayedCount,
		)
	}
}
