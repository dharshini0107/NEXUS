package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	"github.com/dharshini0107/nexus/internal/storage"
)

func BenchmarkWorkerEndToEnd(b *testing.B) {
	store, err := storage.OpenSQLite(b.TempDir() + "/worker-benchmark.db")
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()
	now := time.Now().UTC()

	for i := 0; i < b.N; i++ {
		job := jobs.Job{
			ID:          fmt.Sprintf("worker-bench-%d", i),
			Type:        "benchmark",
			Payload:     json.RawMessage(`{"value":42}`),
			Status:      "queued",
			CreatedAt:   now,
			ScheduledAt: now,
			MaxAttempts: 1,
		}
		if err := store.Create(ctx, job); err != nil {
			b.Fatal(err)
		}
	}

	var handled atomic.Uint64

	previousLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer slog.SetDefault(previousLogger)

	pool := NewPool(store, 4)
	pool.pollInterval = time.Millisecond
	pool.Register("benchmark", func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		handled.Add(1)
		return json.RawMessage(`{"processed":true}`), nil
	})

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	b.ReportAllocs()
	b.ResetTimer()

	go func() {
		pool.Run(runCtx)
		close(done)
	}()

	deadline := time.NewTimer(2 * time.Minute)
	ticker := time.NewTicker(2 * time.Millisecond)
	defer deadline.Stop()
	defer ticker.Stop()

	for handled.Load() < uint64(b.N) {
		select {
		case <-deadline.C:
			cancel()
			<-done
			b.Fatalf("worker benchmark timed out: handled %d of %d jobs", handled.Load(), b.N)
		case <-ticker.C:
		}
	}

	for {
		stats, err := store.QueueStats(ctx)
		if err != nil {
			cancel()
			<-done
			b.Fatal(err)
		}
		if stats.Completed == int64(b.N) {
			break
		}

		select {
		case <-deadline.C:
			cancel()
			<-done
			b.Fatalf("completion persistence timed out: completed %d of %d jobs", stats.Completed, b.N)
		case <-ticker.C:
		}
	}

	b.StopTimer()
	cancel()
	<-done

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/s")
}
