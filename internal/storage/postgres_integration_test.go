package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

func newPostgresTestStore(t *testing.T) (*PostgresStore, string) {
	t.Helper()

	dsn := os.Getenv("NEXUS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("NEXUS_TEST_DATABASE_URL not configured")
	}

	store, err := OpenPostgres(dsn)
	if err != nil {
		t.Fatalf("open PostgreSQL: %v", err)
	}

	prefix := fmt.Sprintf("pgtest_%d_", time.Now().UnixNano())

	t.Cleanup(func() {
		_, err := store.db.Exec(
			`DELETE FROM jobs WHERE id LIKE $1`,
			prefix+"%",
		)
		if err != nil {
			t.Errorf("cleanup PostgreSQL test jobs: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Errorf("close PostgreSQL: %v", err)
		}
	})

	return store, prefix
}

func createPostgresTestJob(
	t *testing.T,
	store *PostgresStore,
	id string,
	maxAttempts int,
) {
	t.Helper()

	payload := json.RawMessage(`{"task":"integration-test"}`)

	err := store.Create(context.Background(), jobs.Job{
		ID:          id,
		Type:        "integration_test",
		Payload:     payload,
		Status:      "queued",
		MaxAttempts: maxAttempts,
	})
	if err != nil {
		t.Fatalf("create job %s: %v", id, err)
	}
}

func TestPostgresCRUDAndExecution(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()
	id := prefix + "crud"

	createPostgresTestJob(t, store, id, 3)

	job, err := store.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != "queued" {
		t.Fatalf("expected queued, got %s", job.Status)
	}

	claimed, err := store.ClaimNext(ctx, "worker-a", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if claimed.ID != id {
		t.Fatalf("claimed wrong job: %s", claimed.ID)
	}
	if claimed.Attempt != 1 || claimed.FencingToken != 1 {
		t.Fatalf("unexpected claim metadata: %+v", claimed)
	}

	if err := store.Heartbeat(
		ctx, id, "worker-a", claimed.FencingToken, 5*time.Second,
	); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}

	if err := store.Complete(
		ctx, id, "worker-a", claimed.FencingToken,
		[]byte(`{"result":"success"}`),
	); err != nil {
		t.Fatalf("complete: %v", err)
	}

	job, err = store.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != "completed" {
		t.Fatalf("expected completed, got %s", job.Status)
	}
	if string(job.Result) != `{"result": "success"}` &&
		string(job.Result) != `{"result":"success"}` {
		t.Fatalf("unexpected result: %s", job.Result)
	}
}

func TestPostgresConcurrentClaims(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()

	const (
		jobCount    = 40
		workerCount = 10
	)

	for i := 0; i < jobCount; i++ {
		createPostgresTestJob(
			t, store, fmt.Sprintf("%sjob_%d", prefix, i), 3,
		)
	}

	var mu sync.Mutex
	claimedIDs := make(map[string]bool)
	var wg sync.WaitGroup
	errCh := make(chan error, workerCount)

	for worker := 0; worker < workerCount; worker++ {
		wg.Add(1)

		go func(worker int) {
			defer wg.Done()
			workerID := fmt.Sprintf("concurrent-worker-%d", worker)

			for {
				job, err := store.ClaimNext(ctx, workerID, 30*time.Second)

				if errors.Is(err, ErrNoJobs) {
					return
				}
				if err != nil {
					errCh <- err
					return
				}

				mu.Lock()
				if claimedIDs[job.ID] {
					mu.Unlock()
					errCh <- fmt.Errorf("duplicate claim: %s", job.ID)
					return
				}
				claimedIDs[job.ID] = true
				mu.Unlock()
			}
		}(worker)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Error(err)
	}

	if len(claimedIDs) != jobCount {
		t.Fatalf("expected %d unique claims, got %d",
			jobCount, len(claimedIDs))
	}
}

func TestPostgresIdempotency(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()

	key := prefix + "idempotency-key"
	fingerprint := "request-hash-1"

	job := jobs.Job{
		ID:          prefix + "idempotent",
		Type:        "integration_test",
		Payload:     json.RawMessage(`{"value":1}`),
		Status:      "queued",
		MaxAttempts: 3,
	}

	first, replayed, err := store.CreateIdempotent(
		ctx, job, key, fingerprint, true,
	)
	if err != nil {
		t.Fatal(err)
	}
	if replayed {
		t.Fatal("first request must not be a replay")
	}

	second, replayed, err := store.CreateIdempotent(
		ctx, job, key, fingerprint, true,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !replayed {
		t.Fatal("second request should be a replay")
	}
	if first.ID != second.ID {
		t.Fatalf("expected same ID, got %s and %s", first.ID, second.ID)
	}

	_, _, err = store.CreateIdempotent(
		ctx, job, key, "different-hash", true,
	)
	if !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected idempotency conflict, got %v", err)
	}
}

func TestPostgresRetryAndDeadLetter(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()
	id := prefix + "retry"

	createPostgresTestJob(t, store, id, 1)

	claimed, err := store.ClaimNext(ctx, "retry-worker", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Fail(
		ctx, id, "retry-worker", claimed.FencingToken, "test failure",
	); err != nil {
		t.Fatal(err)
	}

	job, err := store.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != "dead" {
		t.Fatalf("expected dead, got %s", job.Status)
	}

	deadJobs, err := store.ListDead(ctx, 50)
	if err != nil {
		t.Fatal(err)
	}

	found := false
	for _, dead := range deadJobs {
		if dead.ID == id {
			found = true
		}
	}
	if !found {
		t.Fatal("job missing from dead-letter list")
	}

	if err := store.RetryDead(ctx, id); err != nil {
		t.Fatal(err)
	}

	job, err = store.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != "queued" || job.Attempt != 0 {
		t.Fatalf("unexpected retry state: %+v", job)
	}
}

func TestPostgresFencingRejectsStaleWorker(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()
	id := prefix + "fencing"

	createPostgresTestJob(t, store, id, 3)

	oldClaim, err := store.ClaimNext(ctx, "worker-a", 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(200 * time.Millisecond)

	newClaim, err := store.ClaimNext(ctx, "worker-b", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	if newClaim.FencingToken <= oldClaim.FencingToken {
		t.Fatalf("fencing token did not increase: old=%d new=%d",
			oldClaim.FencingToken, newClaim.FencingToken)
	}

	err = store.Complete(
		ctx, id, "worker-a", oldClaim.FencingToken,
		[]byte(`{"result":"stale"}`),
	)
	if !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("expected stale worker rejection, got %v", err)
	}

	if err := store.Complete(
		ctx, id, "worker-b", newClaim.FencingToken,
		[]byte(`{"result":"current"}`),
	); err != nil {
		t.Fatalf("current worker should complete: %v", err)
	}
}

func TestPostgresCancellation(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()
	id := prefix + "cancel"

	createPostgresTestJob(t, store, id, 3)

	if err := store.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}

	job, err := store.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != "cancelled" {
		t.Fatalf("expected cancelled, got %s", job.Status)
	}

	if err := store.Cancel(ctx, id); !errors.Is(err, ErrNotCancellable) {
		t.Fatalf("expected ErrNotCancellable, got %v", err)
	}
}
func TestPostgresIdempotencyImmediateJob(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()

	job := jobs.Job{
		ID:      prefix + "immediate",
		Type:    "integration_test",
		Payload: json.RawMessage(`{"value":1}`),
		Status:  "queued",
	}

	first, replayed, err := store.CreateIdempotent(
		ctx, job, prefix+"immediate-key", "hash-immediate", true,
	)
	if err != nil {
		t.Fatalf("immediate job creation failed: %v", err)
	}
	if replayed {
		t.Fatal("first request unexpectedly replayed")
	}

	second, replayed, err := store.CreateIdempotent(
		ctx, job, prefix+"immediate-key", "hash-immediate", true,
	)
	if err != nil {
		t.Fatalf("immediate job replay failed: %v", err)
	}
	if !replayed {
		t.Fatal("expected replay on second request")
	}
	if first.ID != second.ID {
		t.Fatalf("job IDs differ: %s != %s", first.ID, second.ID)
	}
}

func TestPostgresIndependentStoreInstances(t *testing.T) {
	store1, prefix := newPostgresTestStore(t)

	dsn := os.Getenv("NEXUS_TEST_DATABASE_URL")
	store2, err := OpenPostgres(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()

	ctx := context.Background()

	const (
		jobCount    = 60
		workerCount = 8
	)

	for i := 0; i < jobCount; i++ {
		createPostgresTestJob(
			t, store1, fmt.Sprintf("%sinstance_%d", prefix, i), 3,
		)
	}

	stores := []*PostgresStore{
		store1,
		store2,
	}

	var mu sync.Mutex
	claimedIDs := make(map[string]bool)
	var wg sync.WaitGroup
	errCh := make(chan error, workerCount)

	for i := 0; i < workerCount; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			store := stores[i%len(stores)]
			workerID := fmt.Sprintf("instance-worker-%d", i)

			for {
				job, err := store.ClaimNext(
					ctx, workerID, 30*time.Second,
				)

				if errors.Is(err, ErrNoJobs) {
					return
				}
				if err != nil {
					errCh <- fmt.Errorf("worker %d: %w", i, err)
					return
				}

				mu.Lock()
				if claimedIDs[job.ID] {
					mu.Unlock()
					errCh <- fmt.Errorf("duplicate claim: %s", job.ID)
					return
				}
				claimedIDs[job.ID] = true
				mu.Unlock()
			}
		}(i)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Error(err)
	}

	if len(claimedIDs) != jobCount {
		t.Fatalf(
			"expected %d unique claims across independent stores, got %d",
			jobCount, len(claimedIDs),
		)
	}
}
