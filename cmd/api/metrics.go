package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/dharshini0107/nexus/internal/storage"
)

func queueMetricsHandler(store storage.JobStore) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		queue, err := store.QueueStats(ctx)

		w.Header().Set(
			"Content-Type",
			"text/plain; version=0.0.4; charset=utf-8",
		)

		available := 1
		if err != nil {
			available = 0
		}

		fmt.Fprintln(w, "# HELP nexus_queue_metrics_available Whether queue metrics were retrieved successfully.")
		fmt.Fprintln(w, "# TYPE nexus_queue_metrics_available gauge")
		fmt.Fprintf(w, "nexus_queue_metrics_available %d\n", available)

		if err != nil {
			return
		}

		values := []struct {
			name  string
			help  string
			value float64
		}{
			{"nexus_queue_jobs", "Total queued jobs.", float64(queue.Queued)},
			{"nexus_running_jobs", "Jobs currently running.", float64(queue.Running)},
			{"nexus_completed_jobs", "Completed jobs in storage.", float64(queue.Completed)},
			{"nexus_dead_jobs", "Dead-lettered jobs in storage.", float64(queue.Dead)},
			{"nexus_cancelled_jobs", "Cancelled jobs in storage.", float64(queue.Cancelled)},
			{"nexus_oldest_queued_wait_seconds", "Age of the oldest due queued job in seconds.", queue.OldestQueuedWaitSeconds},
		}

		for _, metric := range values {
			fmt.Fprintf(w, "# HELP %s %s\n", metric.name, metric.help)
			fmt.Fprintf(w, "# TYPE %s gauge\n", metric.name)
			fmt.Fprintf(w, "%s %.3f\n", metric.name, metric.value)
		}
	})
}
