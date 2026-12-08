package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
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

	now := time.Now().UTC()
	scheduledAt := now

	if req.RunAt != nil {
		scheduledAt = req.RunAt.UTC()

		if scheduledAt.Before(now) {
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

	if err := s.store.Create(r.Context(), job); err != nil {
		log.Printf("failed to persist job: %v", err)
		http.Error(w, "could not create job",
			http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusCreated, job)
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	job, err := s.store.Get(r.Context(), id)

	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}

	if err != nil {
		log.Printf("failed to retrieve job: %v", err)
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
		http.Error(w, "could not list dead jobs", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, jobs)
}

func (s *Server) retryDeadJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	if err := s.store.RetryDead(r.Context(), id); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			http.Error(w, "dead job not found", http.StatusNotFound)
			return
		}
		http.Error(w, "could not retry job", http.StatusInternalServerError)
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
		log.Printf("failed to cancel job %s: %v", id, err)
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
	if err := os.MkdirAll("data", 0755); err != nil {
		log.Fatal(err)
	}

	store, err := storage.OpenSQLite("data/nexus.db")
	if err != nil {
		log.Fatal("database initialization failed: ", err)
	}
	defer store.Close()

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

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go pool.Run(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", server.health)
	mux.HandleFunc("POST /v1/jobs", server.createJob)
	mux.HandleFunc("GET /v1/jobs/{id}", server.getJob)
	mux.HandleFunc("GET /v1/jobs/dead", server.listDeadJobs)
	mux.HandleFunc("POST /v1/jobs/{id}/retry", server.retryDeadJob)
	mux.HandleFunc("DELETE /v1/jobs/{id}", server.cancelJob)

	log.Println("NEXUS API listening on http://localhost:8080")

	if err := http.ListenAndServe(":8080", mux); err != nil {
		log.Fatal(err)
	}
}
