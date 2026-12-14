package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

func benchmarkSQLiteStore(b *testing.B) *SQLiteStore {
	b.Helper()

	store, err := OpenSQLite(b.TempDir() + "/benchmark.db")
	if err != nil {
		b.Fatal(err)
	}

	b.Cleanup(func() {
		if err := store.Close(); err != nil {
			b.Error(err)
		}
	})

	return store
}

func benchmarkJob(id string) jobs.Job {
	now := time.Now().UTC()

	return jobs.Job{
		ID:          id,
		Type:        "benchmark",
		Payload:     json.RawMessage(`{"benchmark":true}`),
		Status:      "queued",
		CreatedAt:   now,
		ScheduledAt: now,
		MaxAttempts: 3,
	}
}

func reportJobsPerSecond(b *testing.B) {
	b.Helper()
	if b.Elapsed() > 0 {
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/s")
	}
}

func BenchmarkSQLiteCreate(b *testing.B) {
	store := benchmarkSQLiteStore(b)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		job := benchmarkJob(fmt.Sprintf("create-%d", i))

		if err := store.Create(ctx, job); err != nil {
			b.Fatal(err)
		}
	}

	b.StopTimer()
	reportJobsPerSecond(b)
}

func BenchmarkSQLiteClaimNext(b *testing.B) {
	store := benchmarkSQLiteStore(b)
	ctx := context.Background()

	// Prepare the queue outside the measured section.
	for i := 0; i < b.N; i++ {
		if err := store.Create(
			ctx,
			benchmarkJob(fmt.Sprintf("claim-%d", i)),
		); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := store.ClaimNext(
			ctx,
			"benchmark-worker",
			30*time.Second,
		)
		if err != nil {
			b.Fatal(err)
		}
	}

	b.StopTimer()
	reportJobsPerSecond(b)
}

func BenchmarkSQLiteConcurrentCreate(b *testing.B) {
	store := benchmarkSQLiteStore(b)
	ctx := context.Background()

	var sequence atomic.Uint64

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := sequence.Add(1)

			job := benchmarkJob(fmt.Sprintf("concurrent-create-%d", id))

			if err := store.Create(ctx, job); err != nil {
				b.Error(err)
				return
			}
		}
	})

	b.StopTimer()
	reportJobsPerSecond(b)
}

func BenchmarkSQLiteConcurrentClaim(b *testing.B) {
	store := benchmarkSQLiteStore(b)
	ctx := context.Background()

	// Seed exactly b.N jobs before timing.
	for i := 0; i < b.N; i++ {
		if err := store.Create(
			ctx,
			benchmarkJob(fmt.Sprintf("concurrent-claim-%d", i)),
		); err != nil {
			b.Fatal(err)
		}
	}

	var claimed atomic.Uint64

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := store.ClaimNext(
				ctx,
				fmt.Sprintf("worker-%d", runtime.GOMAXPROCS(0)),
				30*time.Second,
			)
			if err != nil {
				if errors.Is(err, ErrNoJobs) {
					b.Error("queue unexpectedly exhausted")
				} else {
					b.Error(err)
				}
				return
			}

			claimed.Add(1)
		}
	})

	b.StopTimer()

	if claimed.Load() != uint64(b.N) {
		b.Fatalf("claimed %d jobs; expected %d", claimed.Load(), b.N)
	}

	reportJobsPerSecond(b)
}

func BenchmarkPostgresCreate(b *testing.B) {
	dsn := os.Getenv("NEXUS_TEST_DATABASE_URL")
	if dsn == "" {
		b.Skip("NEXUS_TEST_DATABASE_URL is not configured")
	}

	store, err := OpenPostgres(dsn)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := store.Close(); err != nil {
			b.Error(err)
		}
	})

	ctx := context.Background()
	prefix := fmt.Sprintf("bench-pg-create-%d-", time.Now().UnixNano())

	b.Cleanup(func() {
		_, err := store.db.ExecContext(
			context.Background(),
			"DELETE FROM jobs WHERE left(id, length($1)) = $1",
			prefix,
		)
		if err != nil {
			b.Error(err)
		}
	})

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		job := benchmarkJob(fmt.Sprintf("%s%d", prefix, i))

		if err := store.Create(ctx, job); err != nil {
			b.Fatal(err)
		}
	}

	b.StopTimer()
	reportJobsPerSecond(b)
}

func BenchmarkPostgresClaimNext(b *testing.B) {
	dsn := os.Getenv("NEXUS_TEST_DATABASE_URL")
	if dsn == "" {
		b.Skip("NEXUS_TEST_DATABASE_URL is not configured")
	}

	store, err := OpenPostgres(dsn)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := store.Close(); err != nil {
			b.Error(err)
		}
	})

	ctx := context.Background()
	prefix := fmt.Sprintf("bench-pg-claim-%d-", time.Now().UnixNano())

	b.Cleanup(func() {
		_, err := store.db.ExecContext(
			context.Background(),
			"DELETE FROM jobs WHERE left(id, length($1)) = $1",
			prefix,
		)
		if err != nil {
			b.Error(err)
		}
	})

	for i := 0; i < b.N; i++ {
		if err := store.Create(
			ctx,
			benchmarkJob(fmt.Sprintf("%s%d", prefix, i)),
		); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := store.ClaimNext(
			ctx,
			"benchmark-postgres-worker",
			30*time.Second,
		)
		if err != nil {
			b.Fatal(err)
		}
	}

	b.StopTimer()
	reportJobsPerSecond(b)
}
