package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	"github.com/dharshini0107/nexus/internal/storage"
)

type Server struct {
	store           storage.JobStore
	maxRequestBytes int64
}

type CreateJobRequest struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
	RunAt   *time.Time      `json:"run_at,omitempty"`
}

func requestFingerprint(req CreateJobRequest) (string, error) {
	decoder := json.NewDecoder(strings.NewReader(string(req.Payload)))
	decoder.UseNumber()

	var payload any
	if err := decoder.Decode(&payload); err != nil {
		return "", err
	}

	canonicalPayload, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}

	var runAt int64
	if req.RunAt != nil {
		runAt = req.RunAt.UTC().UnixMilli()
	}

	data, err := json.Marshal(struct {
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
		RunAt   int64           `json:"run_at"`
	}{
		Type:    req.Type,
		Payload: canonicalPayload,
		RunAt:   runAt,
	})
	if err != nil {
		return "", err
	}

	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "healthy",
		"service": "nexus-api",
	})
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	_, err := s.store.QueueStats(ctx)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"status":  "not_ready",
			"service": "nexus-api",
			"reason":  "storage_unavailable",
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ready",
		"service": "nexus-api",
	})
}

func (s *Server) createJob(w http.ResponseWriter, r *http.Request) {
	maxBytes := s.maxRequestBytes
	if maxBytes <= 0 {
		maxBytes = 64 * 1024
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)

	var req CreateJobRequest

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "invalid JSON request", http.StatusBadRequest)
		}
		return
	}

	if req.Type == "" || !json.Valid(req.Payload) {
		http.Error(w, "type and valid JSON payload are required",
			http.StatusBadRequest)
		return
	}

	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		http.Error(w, "request must contain one JSON object",
			http.StatusBadRequest)
		return
	}

	key := r.Header.Get("Idempotency-Key")

	if key != "" {
		if strings.TrimSpace(key) != key || len(key) > 128 {
			http.Error(w, "invalid Idempotency-Key",
				http.StatusBadRequest)
			return
		}

		for i := 0; i < len(key); i++ {
			if key[i] < 0x21 || key[i] > 0x7e {
				http.Error(w, "invalid Idempotency-Key",
					http.StatusBadRequest)
				return
			}
		}
	}

	now := time.Now().UTC()
	scheduledAt := now

	if req.RunAt != nil {
		scheduledAt = req.RunAt.UTC()

		if scheduledAt.Before(now) && key == "" {
			http.Error(w, "run_at must not be in the past",
				http.StatusBadRequest)
			return
		}
	}

	id, err := newID()
	if err != nil {
		http.Error(w, "could not generate job ID",
			http.StatusInternalServerError)
		return
	}

	job := jobs.Job{
		ID:          id,
		Type:        req.Type,
		Payload:     req.Payload,
		Status:      "queued",
		CreatedAt:   now,
		ScheduledAt: scheduledAt,
	}

	status := http.StatusCreated

	if key != "" {
		fingerprint, err := requestFingerprint(req)
		if err != nil {
			http.Error(w, "could not fingerprint request",
				http.StatusInternalServerError)
			return
		}

		existing, created, err := s.store.CreateIdempotent(
			r.Context(),
			job,
			key,
			fingerprint,
			req.RunAt != nil,
		)

		if errors.Is(err, storage.ErrPayloadTooLarge) {
			http.Error(w, "job payload too large", http.StatusRequestEntityTooLarge)
			return
		}
		if errors.Is(err, storage.ErrQueueFull) {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "queue capacity reached", http.StatusServiceUnavailable)
			return
		}

		if errors.Is(err, storage.ErrScheduledInPast) {
			http.Error(w, "run_at must not be in the past",
				http.StatusBadRequest)
			return
		}

		if errors.Is(err, storage.ErrIdempotencyConflict) {
			http.Error(w, "idempotency key already used with different request",
				http.StatusConflict)
			return
		}

		if err != nil {
			slog.Error("failed to persist idempotent job",
				"job_id", id,
				"error", err,
			)
			http.Error(w, "could not create job",
				http.StatusInternalServerError)
			return
		}

		job = existing

		if !created {
			status = http.StatusOK
			w.Header().Set("Idempotency-Replayed", "true")
		}
	} else {
		if err := s.store.Create(r.Context(), job); err != nil {
			if errors.Is(err, storage.ErrPayloadTooLarge) {
				http.Error(w, "job payload too large", http.StatusRequestEntityTooLarge)
				return
			}
			if errors.Is(err, storage.ErrQueueFull) {
				w.Header().Set("Retry-After", "1")
				http.Error(w, "queue capacity reached", http.StatusServiceUnavailable)
				return
			}
			slog.Error("failed to persist job", "error", err)
			http.Error(w, "could not create job",
				http.StatusInternalServerError)
			return
		}
	}

	writeJSON(w, status, job)
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	job, err := s.store.Get(r.Context(), id)

	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}

	if err != nil {
		slog.Error("failed to retrieve job", "job_id", id, "error", err)
		http.Error(w, "could not retrieve job",
			http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, job)
}

func newID() (string, error) {
	b := make([]byte, 16)

	if _, err := rand.Read(b); err != nil {
		return "", err
	}

	return hex.EncodeToString(b), nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (s *Server) listDeadJobs(w http.ResponseWriter, r *http.Request) {
	jobs, err := s.store.ListDead(r.Context(), 50)
	if err != nil {
		http.Error(w, "could not list dead jobs",
			http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, jobs)
}

func (s *Server) listDeadJobsPage(w http.ResponseWriter, r *http.Request) {
	store, ok := s.store.(storage.DeadPageStore)
	if !ok {
		http.Error(w, "pagination is unavailable", http.StatusNotImplemented)
		return
	}
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > 100 {
			http.Error(w, "limit must be between 1 and 100", http.StatusBadRequest)
			return
		}
		limit = parsed
	}
	var before *time.Time
	beforeID := ""
	if cursor := r.URL.Query().Get("cursor"); cursor != "" {
		decoded, err := base64.RawURLEncoding.DecodeString(cursor)
		if err != nil {
			http.Error(w, "invalid cursor", http.StatusBadRequest)
			return
		}
		parts := strings.SplitN(string(decoded), "|", 2)
		if len(parts) != 2 || parts[1] == "" {
			http.Error(w, "invalid cursor", http.StatusBadRequest)
			return
		}
		parsed, err := time.Parse(time.RFC3339Nano, parts[0])
		if err != nil {
			http.Error(w, "invalid cursor", http.StatusBadRequest)
			return
		}
		before = &parsed
		beforeID = parts[1]
	}
	items, err := store.ListDeadPage(r.Context(), limit+1, before, beforeID)
	if err != nil {
		http.Error(w, "could not list dead jobs", http.StatusInternalServerError)
		return
	}
	next := ""
	if len(items) > limit {
		last := items[limit-1]
		next = base64.RawURLEncoding.EncodeToString([]byte(last.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + last.ID))
		items = items[:limit]
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "next_cursor": next})
}

func (s *Server) retryDeadJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	err := s.store.RetryDead(r.Context(), id)

	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}

	if errors.Is(err, storage.ErrNotRetryable) {
		http.Error(w, "job is not eligible for retry",
			http.StatusConflict)
		return
	}

	if err != nil {
		slog.Error("failed to retry job", "job_id", id, "error", err)
		http.Error(w, "could not retry job",
			http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{
		"message": "job queued for manual retry",
		"id":      id,
	})
}

func (s *Server) cancelJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	err := s.store.Cancel(r.Context(), id)

	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}

	if errors.Is(err, storage.ErrNotCancellable) {
		http.Error(w, "job cannot be cancelled in its current state",
			http.StatusConflict)
		return
	}

	if err != nil {
		slog.Error("failed to cancel job", "job_id", id, "error", err)
		http.Error(w, "could not cancel job",
			http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{
		"id":      id,
		"status":  "cancelled",
		"message": "job cancelled successfully",
	})
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	store, ok := s.store.(storage.JobListStore)
	if !ok {
		http.Error(w, "job listing is unavailable", http.StatusNotImplemented)
		return
	}

	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > 100 {
			http.Error(w, "limit must be between 1 and 100", http.StatusBadRequest)
			return
		}
		limit = parsed
	}

	items, err := store.ListJobs(r.Context(), limit)
	if err != nil {
		slog.Error("failed to list jobs", "error", err)
		http.Error(w, "could not list jobs", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"jobs": items})
}

func (s *Server) queueStats(w http.ResponseWriter, r *http.Request) {
	stats, err := s.store.QueueStats(r.Context())
	if err != nil {
		slog.Error("failed to retrieve queue statistics", "error", err)
		http.Error(w, "could not retrieve queue statistics",
			http.StatusInternalServerError)
		return
	}

	total := stats.Queued + stats.Running + stats.Completed +
		stats.Dead + stats.Cancelled

	writeJSON(w, http.StatusOK, map[string]any{
		"stats": map[string]any{
			"total":                      total,
			"queued":                     stats.Queued,
			"running":                    stats.Running,
			"completed":                  stats.Completed,
			"dead":                       stats.Dead,
			"cancelled":                  stats.Cancelled,
			"oldest_queued_wait_seconds": stats.OldestQueuedWaitSeconds,
		},
	})
}
func main() {
	if err := run(); err != nil {
		slog.Error("application stopped with an error", "error", err)
		os.Exit(1)
	}
}

const shutdownTimeout = 10 * time.Second

func waitForWorkerShutdown(
	workerDone <-chan struct{},
	timeout time.Duration,
) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-workerDone:
		return nil
	case <-timer.C:
		return fmt.Errorf("worker shutdown timed out after %s", timeout)
	}
}
