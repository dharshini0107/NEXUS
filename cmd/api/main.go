package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	"github.com/dharshini0107/nexus/internal/storage"
	"github.com/dharshini0107/nexus/internal/worker"
)

type Server struct {
	store storage.JobStore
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

func (s *Server) createJob(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 64*1024)

	var req CreateJobRequest

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&req); err != nil {
		http.Error(w, "invalid JSON request", http.StatusBadRequest)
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

		// Handle scheduled jobs whose run_at is in the past.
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

func main() {
	if err := run(); err != nil {
		slog.Error("application stopped with an error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	// Configure structured JSON logging.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	var store storage.JobStore
	var closeStore func() error
	var backend string

	dsn := os.Getenv("NEXUS_DATABASE_URL")

	if dsn != "" {
		postgresStore, err := storage.OpenPostgres(dsn)
		if err != nil {
			return fmt.Errorf("initialize PostgreSQL: %w", err)
		}

		store = postgresStore
		closeStore = postgresStore.Close
		backend = "postgresql"
	} else {
		if err := os.MkdirAll("data", 0755); err != nil {
			return err
		}

		sqliteStore, err := storage.OpenSQLite("data/nexus.db")
		if err != nil {
			return fmt.Errorf("initialize SQLite: %w", err)
		}

		store = sqliteStore
		closeStore = sqliteStore.Close
		backend = "sqlite"
	}

	defer func() {
		if err := closeStore(); err != nil {
			slog.Error("database close failed", "error", err)
		}
	}()

	slog.Info("database initialized", "backend", backend)

	server := &Server{
		store: store,
	}

	pool := worker.NewPool(store, 3)

	pool.Register("report_generation", func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		var request struct {
			ReportID string `json:"report_id"`
			Format   string `json:"format"`
		}

		if err := json.Unmarshal(payload, &request); err != nil {
			return nil, err
		}

		if request.ReportID == "" || request.Format == "" {
			return nil, errors.New("report_id and format are required")
		}

		result := map[string]any{
			"report_id": request.ReportID,
			"format":    request.Format,
			"message":   "Report generation completed",
		}

		return json.Marshal(result)
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", server.health)
	mux.Handle("GET /metrics", pool.MetricsHandler())
	mux.HandleFunc("POST /v1/jobs", server.createJob)
	mux.HandleFunc("GET /v1/jobs/{id}", server.getJob)
	mux.HandleFunc("GET /v1/jobs/dead", server.listDeadJobs)
	mux.HandleFunc("POST /v1/jobs/{id}/retry", server.retryDeadJob)
	mux.HandleFunc("DELETE /v1/jobs/{id}", server.cancelJob)

	httpServer := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	// Start workers and track their completion.
	workerCtx, stopWorkers := context.WithCancel(context.Background())
	workerDone := make(chan struct{})

	go func() {
		defer close(workerDone)
		pool.Run(workerCtx)
	}()

	// Listen for operating-system shutdown signals.
	signalCtx, stopSignals := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stopSignals()

	serverErr := make(chan error, 1)

	go func() {
		slog.Info(
			"API server starting",
			"address", ":8080",
		)
		serverErr <- httpServer.ListenAndServe()
	}()

	select {
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("HTTP server failed", "error", err)
		} else {
			err = nil
		}

		stopWorkers()

		select {
		case <-workerDone:
			return err
		case <-time.After(10 * time.Second):
			return errors.New("worker shutdown timed out")
		}

	case <-signalCtx.Done():
		slog.Info("shutdown signal received")

		// First, allow active HTTP requests to finish.
		shutdownCtx, cancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)

		err := httpServer.Shutdown(shutdownCtx)
		cancel()

		if err != nil {
			slog.Error("HTTP graceful shutdown failed", "error", err)
			_ = httpServer.Close()
		}

		// Then stop the worker pool.
		slog.Info("stopping workers")
		stopWorkers()

		select {
		case <-workerDone:
			slog.Info("all workers stopped")
		case <-time.After(10 * time.Second):
			slog.Error("worker shutdown timed out")
		}

		slog.Info("NEXUS shutdown complete")
		return nil
	}
}
