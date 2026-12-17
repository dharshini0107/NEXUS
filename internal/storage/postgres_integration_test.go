package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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
			`DELETE FROM jobs WHERE left(id, length($1)) = $1`,
			prefix,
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

	first, created, err := store.CreateIdempotent(
		ctx, job, key, fingerprint, true,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !created {
		t.Fatal("first request must be marked as created")
	}

	second, created, err := store.CreateIdempotent(
		ctx, job, key, fingerprint, true,
	)
	if err != nil {
		t.Fatal(err)
	}
	if created {
		t.Fatal("second request should not be marked as created")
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

	first, created, err := store.CreateIdempotent(
		ctx, job, prefix+"immediate-key", "hash-immediate", true,
	)
	if err != nil {
		t.Fatalf("immediate job creation failed: %v", err)
	}
	if !created {
		t.Fatal("first request was not marked as created")
	}

	second, created, err := store.CreateIdempotent(
		ctx, job, prefix+"immediate-key", "hash-immediate", true,
	)
	if err != nil {
		t.Fatalf("immediate job replay failed: %v", err)
	}
	if created {
		t.Fatal("second request was incorrectly marked as created")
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

// TestPostgresWorkerProcessHelper is invoked by the integration test as
// a separate operating-system process. It claims one job, publishes the
// claim metadata, and stays alive until the parent kills it.
func TestPostgresWorkerProcessHelper(t *testing.T) {
	if os.Getenv("NEXUS_PROCESS_HELPER") != "1" {
		return
	}

	dsn := os.Getenv("NEXUS_PROCESS_DSN")
	workerID := os.Getenv("NEXUS_PROCESS_WORKER_ID")
	resultPath := os.Getenv("NEXUS_PROCESS_RESULT_PATH")

	store, err := OpenPostgres(dsn)
	if err != nil {
		t.Fatalf("helper open PostgreSQL: %v", err)
	}
	defer store.Close()

	ctx := context.Background()

	var job jobs.Job

	claimDeadline := time.Now().Add(15 * time.Second)

	for {
		claimed, err := store.ClaimNext(ctx, workerID, 2*time.Second)
		if err == nil {
			job = claimed
			break
		}

		if !errors.Is(err, ErrNoJobs) {
			t.Fatalf("helper claim job: %v", err)
		}

		if time.Now().After(claimDeadline) {
			t.Fatalf("timed out waiting for a claimable job")
		}

		time.Sleep(25 * time.Millisecond)
	}

	result, err := json.Marshal(struct {
		JobID        string `json:"job_id"`
		WorkerID     string `json:"worker_id"`
		FencingToken int64  `json:"fencing_token"`
	}{
		JobID:        job.ID,
		WorkerID:     workerID,
		FencingToken: job.FencingToken,
	})
	if err != nil {
		t.Fatalf("marshal helper claim: %v", err)
	}

	tempPath := resultPath + ".tmp"

	if err := os.WriteFile(tempPath, result, 0600); err != nil {
		t.Fatalf("write helper result: %v", err)
	}

	if err := os.Rename(tempPath, resultPath); err != nil {
		t.Fatalf("publish helper result: %v", err)
	}

	// Keep renewing the lease. The parent test kills one process
	// while the other continues to own its job.
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		if err := store.Heartbeat(
			ctx,
			job.ID,
			workerID,
			job.FencingToken,
			2*time.Second,
		); err != nil {
			t.Fatalf("helper heartbeat: %v", err)
		}
	}
}

type postgresProcessClaim struct {
	JobID        string `json:"job_id"`
	WorkerID     string `json:"worker_id"`
	FencingToken int64  `json:"fencing_token"`
}

func startPostgresWorkerProcess(
	t *testing.T,
	dsn string,
	workerID string,
	resultPath string,
) *exec.Cmd {
	t.Helper()

	cmd := exec.Command(
		os.Args[0],
		"-test.run=^TestPostgresWorkerProcessHelper$",
	)

	cmd.Env = append(
		os.Environ(),
		"NEXUS_PROCESS_HELPER=1",
		"NEXUS_PROCESS_DSN="+dsn,
		"NEXUS_PROCESS_WORKER_ID="+workerID,
		"NEXUS_PROCESS_RESULT_PATH="+resultPath,
	)

	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("start worker process %s: %v", workerID, err)
	}

	return cmd
}

func waitForPostgresProcessClaim(
	t *testing.T,
	cmd *exec.Cmd,
	resultPath string,
) postgresProcessClaim {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)

	for time.Now().Before(deadline) {
		data, err := os.ReadFile(resultPath)
		if err == nil {
			var claim postgresProcessClaim
			if err := json.Unmarshal(data, &claim); err != nil {
				t.Fatalf("decode process claim: %v", err)
			}

			return claim
		}

		time.Sleep(25 * time.Millisecond)
	}

	_ = cmd.Process.Kill()
	_ = cmd.Wait()

	t.Fatalf("worker process did not publish its claim")
	return postgresProcessClaim{}
}

func stopPostgresWorkerProcess(t *testing.T, cmd *exec.Cmd) {
	t.Helper()

	if cmd == nil || cmd.Process == nil {
		return
	}

	_ = cmd.Process.Kill()

	// A non-nil error is expected because the process was killed.
	_ = cmd.Wait()
}

func TestPostgresSeparateProcessCrashRecovery(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()

	dsn := os.Getenv("NEXUS_TEST_DATABASE_URL")

	firstJobID := prefix + "process_first"
	secondJobID := prefix + "process_second"

	createPostgresTestJob(t, store, firstJobID, 3)
	createPostgresTestJob(t, store, secondJobID, 3)

	firstResult := filepath.Join(t.TempDir(), "first.json")
	secondResult := filepath.Join(t.TempDir(), "second.json")
	recoveryResult := filepath.Join(t.TempDir(), "recovery.json")

	firstWorkerID := prefix + "process_worker_a"
	secondWorkerID := prefix + "process_worker_b"
	recoveryWorkerID := prefix + "process_worker_c"

	firstProcess := startPostgresWorkerProcess(
		t, dsn, firstWorkerID, firstResult,
	)
	defer stopPostgresWorkerProcess(t, firstProcess)

	secondProcess := startPostgresWorkerProcess(
		t, dsn, secondWorkerID, secondResult,
	)
	defer stopPostgresWorkerProcess(t, secondProcess)

	firstClaim := waitForPostgresProcessClaim(
		t, firstProcess, firstResult,
	)
	secondClaim := waitForPostgresProcessClaim(
		t, secondProcess, secondResult,
	)

	// Two separate processes must not own the same job.
	if firstClaim.JobID == secondClaim.JobID {
		t.Fatalf(
			"duplicate active claim across processes: %s",
			firstClaim.JobID,
		)
	}

	if firstClaim.JobID != firstJobID && firstClaim.JobID != secondJobID {
		t.Fatalf("unexpected first process claim: %s", firstClaim.JobID)
	}

	if secondClaim.JobID != firstJobID && secondClaim.JobID != secondJobID {
		t.Fatalf("unexpected second process claim: %s", secondClaim.JobID)
	}

	// Kill the first worker without completing or releasing its job.
	stopPostgresWorkerProcess(t, firstProcess)

	// The second process remains alive and owns the other job.
	// A third process must reclaim the first process's expired lease.
	recoveryProcess := startPostgresWorkerProcess(
		t, dsn, recoveryWorkerID, recoveryResult,
	)
	defer stopPostgresWorkerProcess(t, recoveryProcess)

	recoveryClaim := waitForPostgresProcessClaim(
		t, recoveryProcess, recoveryResult,
	)

	if recoveryClaim.JobID != firstClaim.JobID {
		t.Fatalf(
			"expected recovery of abandoned job %s, got %s",
			firstClaim.JobID,
			recoveryClaim.JobID,
		)
	}

	if recoveryClaim.FencingToken <= firstClaim.FencingToken {
		t.Fatalf(
			"fencing token did not increase after recovery: old=%d new=%d",
			firstClaim.FencingToken,
			recoveryClaim.FencingToken,
		)
	}

	// The old process must no longer be allowed to heartbeat or complete.
	if err := store.Heartbeat(
		ctx,
		firstClaim.JobID,
		firstClaim.WorkerID,
		firstClaim.FencingToken,
		5*time.Second,
	); !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("expected stale heartbeat rejection, got %v", err)
	}

	if err := store.Complete(
		ctx,
		firstClaim.JobID,
		firstClaim.WorkerID,
		firstClaim.FencingToken,
		[]byte(`{"result":"stale"}`),
	); !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("expected stale completion rejection, got %v", err)
	}

	// The new owner can complete the recovered job.
	if err := store.Complete(
		ctx,
		recoveryClaim.JobID,
		recoveryClaim.WorkerID,
		recoveryClaim.FencingToken,
		[]byte(`{"result":"recovered"}`),
	); err != nil {
		t.Fatalf("recovered worker could not complete job: %v", err)
	}

	job, err := store.Get(ctx, firstClaim.JobID)
	if err != nil {
		t.Fatal(err)
	}

	if job.Status != "completed" {
		t.Fatalf("expected completed after recovery, got %s", job.Status)
	}
}

func TestPostgresExpiredLeaseAtMaxAttemptsMovesJobToDead(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()
	id := prefix + "exhausted_lease"

	createPostgresTestJob(t, store, id, 1)

	first, err := store.ClaimNext(ctx, "crashed-worker", 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if first.ID != id {
		t.Fatalf("claimed unexpected job: %s", first.ID)
	}

	time.Sleep(time.Until(time.UnixMilli(first.LeaseUntil)) + 100*time.Millisecond)

	_, err = store.ClaimNext(ctx, "recovery-worker", time.Second)
	if !errors.Is(err, ErrNoJobs) {
		t.Fatalf("expected ErrNoJobs after exhausting attempts, got %v", err)
	}

	saved, err := store.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}

	if saved.Status != "dead" {
		t.Fatalf("expected dead after lease expiry, got %s", saved.Status)
	}
	if saved.Attempt != 1 {
		t.Fatalf("expected 1 attempt, got %d", saved.Attempt)
	}
	if saved.LeaseUntil != 0 {
		t.Fatalf("expected cleared lease, got %d", saved.LeaseUntil)
	}
	if saved.WorkerID != "" {
		t.Fatalf("expected cleared worker ID, got %q", saved.WorkerID)
	}
}

func TestPostgresQueueCapacityRejectsNewJobs(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	store.SetMaxQueued(1)
	createPostgresTestJob(t, store, prefix+"capacity-one", 3)
	err := store.Create(context.Background(), jobs.Job{
		ID: prefix + "capacity-two", Type: "integration_test",
		Payload: json.RawMessage(`{}`), Status: "queued", MaxAttempts: 3,
	})
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("second create error = %v, want ErrQueueFull", err)
	}
}

func TestPostgresPurgeTerminalBefore(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()
	old := time.Now().UTC().Add(-48 * time.Hour)

	for _, status := range []string{
		"completed", "dead", "cancelled", "queued",
	} {
		id := prefix + status
		createPostgresTestJob(t, store, id, 3)

		var terminalAt any = old
		if status == "queued" {
			terminalAt = nil
		}

		if _, err := store.db.ExecContext(
			ctx,
			`UPDATE jobs
			 SET status = $1, created_at = $2, terminal_at = $3
			 WHERE id = $4`,
			status, old, terminalAt, id,
		); err != nil {
			t.Fatal(err)
		}
	}

	deleted, err := store.PurgeTerminalBefore(
		ctx,
		time.Now().UTC().Add(-24*time.Hour),
		2,
	)
	if err != nil {
		t.Fatal(err)
	}

	if deleted != 2 {
		t.Fatalf("deleted %d rows, want bounded batch of 2", deleted)
	}

	var remaining int
	err = store.db.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM jobs WHERE left(id, length($1)) = $1`,
		prefix,
	).Scan(&remaining)
	if err != nil {
		t.Fatal(err)
	}

	if remaining != 2 {
		t.Fatalf("remaining jobs = %d, want 2", remaining)
	}

	var queued int
	err = store.db.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM jobs WHERE id = $1 AND status = 'queued'`,
		prefix+"queued",
	).Scan(&queued)
	if err != nil {
		t.Fatal(err)
	}

	if queued != 1 {
		t.Fatal("queued job was incorrectly deleted")
	}
}

func TestPostgresListDeadPageUsesStableCursor(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()
	created := time.Now().UTC().Add(-time.Hour)
	for _, suffix := range []string{"a", "b", "c"} {
		id := prefix + "dead-page-" + suffix
		createPostgresTestJob(t, store, id, 1)
		if _, err := store.db.ExecContext(ctx,
			`UPDATE jobs SET status = 'dead', created_at = $1 WHERE id = $2`, created, id); err != nil {
			t.Fatal(err)
		}
	}
	first, err := store.ListDeadPage(ctx, 2, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 2 {
		t.Fatalf("first page length = %d, want 2", len(first))
	}
	last := first[len(first)-1]
	second, err := store.ListDeadPage(ctx, 2, &last.CreatedAt, last.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 1 {
		t.Fatalf("second page length = %d, want 1", len(second))
	}
	if second[0].ID == first[0].ID || second[0].ID == first[1].ID {
		t.Fatal("cursor repeated an item from the first page")
	}
}

func TestPostgresRetentionUsesTerminalTransitionTime(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	id := prefix + "old-created-recently-completed"
	_, err := store.db.ExecContext(ctx, `INSERT INTO jobs (id,type,payload,status,created_at,terminal_at,attempt,max_attempts,scheduled_at) VALUES ($1, 'test', '{}'::jsonb, 'completed', $2, $3, 1, 3, $4)`, id, now.Add(-90*24*time.Hour), now.Add(-time.Hour), now.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := store.PurgeTerminalBefore(ctx, now.Add(-30*24*time.Hour), 100)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 0 {
		t.Fatalf("deleted %d recently completed job(s), want 0", deleted)
	}
	deleted, err = store.PurgeTerminalBefore(ctx, now.Add(0), 100)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Fatalf("deleted %d old terminal job(s), want 1", deleted)
	}
}

func TestPostgresCompleteRecordsTerminalTransitionTime(t *testing.T) {
	store, prefix := newPostgresTestStore(t)
	ctx := context.Background()
	id := prefix + "terminal-transition"
	createPostgresTestJob(t, store, id, 2)
	claimed, err := store.ClaimNext(ctx, "terminal-time-worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Complete(ctx, claimed.ID, claimed.WorkerID, claimed.FencingToken, []byte(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	completed, err := store.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if completed.TerminalAt.IsZero() {
		t.Fatal("terminal_at was not recorded on completion")
	}
}
