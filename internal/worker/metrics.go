package worker

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

type metrics struct {
	activeWorkers       atomic.Int64
	activeJobs          atomic.Int64
	jobsClaimed         atomic.Int64
	jobsCompleted       atomic.Int64
	handlerErrors       atomic.Int64
	failuresRecorded    atomic.Int64
	claimErrors         atomic.Int64
	heartbeatErrors     atomic.Int64
	storageUpdateErrors atomic.Int64
	executionDurationNS atomic.Int64
	executionCount      atomic.Int64
}

type MetricsSnapshot struct {
	ActiveWorkers       int64
	ActiveJobs          int64
	JobsClaimed         int64
	JobsCompleted       int64
	HandlerErrors       int64
	FailuresRecorded    int64
	ClaimErrors         int64
	HeartbeatErrors     int64
	StorageUpdateErrors int64
	ExecutionDurationNS int64
	ExecutionCount      int64
}

func (p *Pool) Ready() bool { return p.metrics.activeWorkers.Load() > 0 }

func (p *Pool) Metrics() MetricsSnapshot {
	return MetricsSnapshot{
		ActiveWorkers:       p.metrics.activeWorkers.Load(),
		ActiveJobs:          p.metrics.activeJobs.Load(),
		JobsClaimed:         p.metrics.jobsClaimed.Load(),
		JobsCompleted:       p.metrics.jobsCompleted.Load(),
		HandlerErrors:       p.metrics.handlerErrors.Load(),
		FailuresRecorded:    p.metrics.failuresRecorded.Load(),
		ClaimErrors:         p.metrics.claimErrors.Load(),
		HeartbeatErrors:     p.metrics.heartbeatErrors.Load(),
		StorageUpdateErrors: p.metrics.storageUpdateErrors.Load(),
		ExecutionDurationNS: p.metrics.executionDurationNS.Load(),
		ExecutionCount:      p.metrics.executionCount.Load(),
	}
}

func (p *Pool) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m := p.Metrics()

		// Queue metrics must not block a metrics scrape indefinitely.
		queueCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		queue, queueErr := p.store.QueueStats(queueCtx)
		cancel()

		w.Header().Set(
			"Content-Type",
			"text/plain; version=0.0.4; charset=utf-8",
		)

		writeGauge := func(name, help string, value int64) {
			fmt.Fprintf(w, "# HELP %s %s\n", name, help)
			fmt.Fprintf(w, "# TYPE %s gauge\n", name)
			fmt.Fprintf(w, "%s %d\n", name, value)
		}

		writeCounter := func(name, help string, value int64) {
			fmt.Fprintf(w, "# HELP %s %s\n", name, help)
			fmt.Fprintf(w, "# TYPE %s counter\n", name)
			fmt.Fprintf(w, "%s %d\n", name, value)
		}

		available := int64(1)
		if queueErr != nil {
			available = 0
		}

		writeGauge(
			"nexus_queue_metrics_available",
			"Whether queue metrics were successfully retrieved from storage.",
			available,
		)

		ready := int64(0)
		if m.ActiveWorkers > 0 {
			ready = 1
		}
		writeGauge("nexus_worker_pool_ready", "Whether at least one worker goroutine is running.", ready)

		writeGauge("nexus_active_workers",
			"Number of worker goroutines currently running.", m.ActiveWorkers)
		writeGauge("nexus_active_jobs",
			"Number of jobs currently being executed.", m.ActiveJobs)

		writeCounter("nexus_jobs_claimed_total",
			"Total jobs successfully claimed by workers.", m.JobsClaimed)
		writeCounter("nexus_jobs_completed_total",
			"Total jobs successfully completed and persisted.", m.JobsCompleted)
		writeCounter("nexus_job_handler_errors_total",
			"Total handler errors, including missing handlers.", m.HandlerErrors)
		writeCounter("nexus_job_failures_recorded_total",
			"Total failed executions successfully recorded by storage.", m.FailuresRecorded)
		writeCounter("nexus_claim_errors_total",
			"Total job claim operations that failed unexpectedly.", m.ClaimErrors)
		writeCounter("nexus_heartbeat_errors_total",
			"Total worker lease heartbeat failures.", m.HeartbeatErrors)
		writeCounter("nexus_storage_update_errors_total",
			"Total failed job state update operations.", m.StorageUpdateErrors)

		fmt.Fprintln(w, "# HELP nexus_job_execution_duration_seconds_sum Total handler execution time in seconds.")
		fmt.Fprintln(w, "# TYPE nexus_job_execution_duration_seconds_sum counter")
		fmt.Fprintf(w, "nexus_job_execution_duration_seconds_sum %.9f\n",
			float64(m.ExecutionDurationNS)/float64(time.Second))

		fmt.Fprintln(w, "# HELP nexus_job_execution_duration_seconds_count Total handler executions observed.")
		fmt.Fprintln(w, "# TYPE nexus_job_execution_duration_seconds_count counter")
		fmt.Fprintf(w, "nexus_job_execution_duration_seconds_count %d\n",
			m.ExecutionCount)

		// Do not emit stale or fabricated queue values during an outage.
		if queueErr != nil {
			return
		}

		writeGauge("nexus_queue_jobs",
			"Total number of queued jobs, including scheduled jobs.", queue.Queued)
		writeGauge("nexus_running_jobs",
			"Number of jobs currently marked running in storage.", queue.Running)
		writeGauge("nexus_completed_jobs",
			"Total number of completed jobs currently in storage.", queue.Completed)
		writeGauge("nexus_dead_jobs",
			"Total number of dead-lettered jobs currently in storage.", queue.Dead)
		writeGauge("nexus_cancelled_jobs",
			"Total number of cancelled jobs currently in storage.", queue.Cancelled)

		fmt.Fprintln(w, "# HELP nexus_oldest_queued_wait_seconds Age in seconds of the oldest due queued job.")
		fmt.Fprintln(w, "# TYPE nexus_oldest_queued_wait_seconds gauge")
		fmt.Fprintf(w, "nexus_oldest_queued_wait_seconds %.3f\n",
			queue.OldestQueuedWaitSeconds)
	})
}
