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

func run() error {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	// Load and validate API authentication configuration before
	// initializing the database.
	apiToken, err := loadAPIToken()
	if err != nil {
		return fmt.Errorf("API authentication configuration: %w", err)
	}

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

	// Never close storage underneath a worker that failed to stop.
	closeStoreOnExit := true

	defer func() {
		if !closeStoreOnExit {
			slog.Error(
				"database close skipped because workers may still be running",
			)
			return
		}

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

	// Public endpoints.
	publicMux := http.NewServeMux()

	publicMux.HandleFunc("GET /healthz", server.health)
	publicMux.HandleFunc("GET /readyz", server.ready)

	// Protected endpoints.
	protectedMux := http.NewServeMux()

	protectedMux.Handle("GET /metrics", pool.MetricsHandler())
	protectedMux.HandleFunc("POST /v1/jobs", server.createJob)
	protectedMux.HandleFunc("GET /v1/jobs/{id}", server.getJob)
	protectedMux.HandleFunc("GET /v1/jobs/dead", server.listDeadJobs)
	protectedMux.HandleFunc("POST /v1/jobs/{id}/retry", server.retryDeadJob)
	protectedMux.HandleFunc("DELETE /v1/jobs/{id}", server.cancelJob)

	// Every other route requires authentication.
	mux := http.NewServeMux()
	mux.Handle("/", bearerAuth(apiToken, protectedMux))

	// Exact public routes take precedence over the catch-all route.
	mux.HandleFunc("GET /healthz", server.health)
	mux.HandleFunc("GET /readyz", server.ready)

	address := configuredAddress()

	httpServer := &http.Server{
		Addr:              address,
		Handler:           mux,
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	workerCtx, stopWorkers := context.WithCancel(context.Background())
	workerDone := make(chan struct{})

	go func() {
		defer close(workerDone)
		pool.Run(workerCtx)
	}()

	signalCtx, stopSignals := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stopSignals()

	serverErr := make(chan error, 1)

	go func() {
		slog.Info("API server starting", "address", address)
		serverErr <- httpServer.ListenAndServe()
	}()

	select {
	case err := <-serverErr:
		var shutdownErrors []error

		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("HTTP server failed", "error", err)
			shutdownErrors = append(
				shutdownErrors,
				fmt.Errorf("HTTP server failed: %w", err),
			)
		}

		// Clean up the HTTP server even when ListenAndServe fails.
		httpCtx, cancelHTTP := context.WithTimeout(
			context.Background(),
			shutdownTimeout,
		)

		httpShutdownErr := httpServer.Shutdown(httpCtx)
		cancelHTTP()

		if httpShutdownErr != nil {
			slog.Error(
				"HTTP graceful shutdown failed",
				"error", httpShutdownErr,
			)

			shutdownErrors = append(
				shutdownErrors,
				fmt.Errorf("HTTP shutdown failed: %w", httpShutdownErr),
			)

			if closeErr := httpServer.Close(); closeErr != nil {
				shutdownErrors = append(
					shutdownErrors,
					fmt.Errorf("force-close HTTP server: %w", closeErr),
				)
			}
		}

		stopWorkers()

		workerErr := waitForWorkerShutdown(
			workerDone,
			shutdownTimeout,
		)

		if workerErr != nil {
			closeStoreOnExit = false
			slog.Error("worker shutdown failed", "error", workerErr)
			shutdownErrors = append(shutdownErrors, workerErr)
		}

		return errors.Join(shutdownErrors...)

	case <-signalCtx.Done():
		slog.Info("shutdown signal received")

		// Drain active HTTP requests first.
		httpCtx, cancelHTTP := context.WithTimeout(
			context.Background(),
			shutdownTimeout,
		)

		httpShutdownErr := httpServer.Shutdown(httpCtx)
		cancelHTTP()

		var shutdownErrors []error

		if httpShutdownErr != nil {
			slog.Error(
				"HTTP graceful shutdown failed",
				"error", httpShutdownErr,
			)

			shutdownErrors = append(
				shutdownErrors,
				fmt.Errorf("HTTP shutdown failed: %w", httpShutdownErr),
			)

			if closeErr := httpServer.Close(); closeErr != nil {
				shutdownErrors = append(
					shutdownErrors,
					fmt.Errorf("force-close HTTP server: %w", closeErr),
				)
			}
		}

		// Stop workers only after HTTP requests have drained.
		slog.Info("stopping workers")
		stopWorkers()

		workerErr := waitForWorkerShutdown(
			workerDone,
			shutdownTimeout,
		)

		if workerErr != nil {
			closeStoreOnExit = false
			slog.Error("worker shutdown failed", "error", workerErr)
			shutdownErrors = append(shutdownErrors, workerErr)
		} else {
			slog.Info("all workers stopped")
		}

		if len(shutdownErrors) > 0 {
			slog.Error("NEXUS shutdown completed with errors")
			return errors.Join(shutdownErrors...)
		}

		slog.Info("NEXUS shutdown complete")
		return nil
	}
}
