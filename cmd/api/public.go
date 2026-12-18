package main

import (
	"net/http"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	"github.com/dharshini0107/nexus/internal/storage"
)

// publicJob is an explicit allowlist. Never serialize jobs.Job publicly.
type publicJob struct {
	ID          string     `json:"id"`
	Type        string     `json:"type"`
	Status      string     `json:"status"`
	CreatedAt   time.Time  `json:"created_at"`
	TerminalAt  *time.Time `json:"terminal_at,omitempty"`
	Attempt     int        `json:"attempt"`
	MaxAttempts int        `json:"max_attempts"`
	ScheduledAt *time.Time `json:"scheduled_at,omitempty"`
}

func toPublicJob(job jobs.Job) publicJob {
	result := publicJob{
		ID:          job.ID,
		Type:        job.Type,
		Status:      job.Status,
		CreatedAt:   job.CreatedAt,
		Attempt:     job.Attempt,
		MaxAttempts: job.MaxAttempts,
	}

	if !job.TerminalAt.IsZero() {
		terminalAt := job.TerminalAt
		result.TerminalAt = &terminalAt
	}

	if !job.ScheduledAt.IsZero() {
		scheduledAt := job.ScheduledAt
		result.ScheduledAt = &scheduledAt
	}

	return result
}

func (s *Server) publicJobs(w http.ResponseWriter, r *http.Request) {
	store, ok := s.store.(storage.JobListStore)
	if !ok {
		http.Error(w, "job listing is unavailable", http.StatusNotImplemented)
		return
	}

	items, err := store.ListJobs(r.Context(), 100)
	if err != nil {
		http.Error(w, "could not list public jobs", http.StatusInternalServerError)
		return
	}

	result := make([]publicJob, 0, len(items))
	for _, job := range items {
		result = append(result, toPublicJob(job))
	}

	writeJSON(w, http.StatusOK, map[string]any{"jobs": result})
}

func (s *Server) publicOverview(w http.ResponseWriter, r *http.Request) {
	stats, err := s.store.QueueStats(r.Context())
	if err != nil {
		http.Error(w, "could not retrieve public overview", http.StatusInternalServerError)
		return
	}

	total := stats.Queued + stats.Running + stats.Completed +
		stats.Dead + stats.Cancelled

	writeJSON(w, http.StatusOK, map[string]any{
		"stats": map[string]any{
			"total":     total,
			"queued":    stats.Queued,
			"running":   stats.Running,
			"completed": stats.Completed,
			"dead":      stats.Dead,
			"cancelled": stats.Cancelled,
		},
	})
}
