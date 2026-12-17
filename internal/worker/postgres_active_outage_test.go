package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	"github.com/dharshini0107/nexus/internal/storage"
)

type claimRecordingStore struct {
	storage.JobStore
	claims      chan jobs.Job
	targetJobID string
}

func (s *claimRecordingStore) ClaimNext(
	ctx context.Context,
	workerID string,
	leaseDuration time.Duration,
) (jobs.Job, error) {
	job, err := s.JobStore.ClaimNext(ctx, workerID, leaseDuration)
	if err == nil && job.ID == s.targetJobID {
		select {
		case s.claims <- job:
		default:
		}
	}
	return job, err
}

func waitForMarker(t *testing.T, path string, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for marker file: %s", path)
}

func writeMarker(path string) error {
	return os.WriteFile(path, []byte("ready"), 0600)
}

func TestPostgresActiveJobOutageRecovery(t *testing.T) {
	dsn := os.Getenv("NEXUS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("NEXUS_TEST_DATABASE_URL not configured")
	}

	readyFile := os.Getenv("NEXUS_OUTAGE_READY_FILE")
	cancelledFile := os.Getenv("NEXUS_OUTAGE_CANCELLED_FILE")
	continueFile := os.Getenv("NEXUS_OUTAGE_CONTINUE_FILE")

	if readyFile == "" || cancelledFile == "" || continueFile == "" {
		t.Skip("active outage marker file paths not configured")
	}

	for _, path := range []string{readyFile, cancelledFile, continueFile} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("remove old marker %s: %v", path, err)
		}
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatalf("create marker directory: %v", err)
		}
	}

	store, err := storage.OpenPostgres(dsn)
	if err != nil {
		t.Fatalf("open PostgreSQL: %v", err)
	}
	defer store.Close()

	testRunID := fmt.Sprintf("%d", time.Now().UnixNano())
	jobID := "active-outage-" + testRunID
	jobType := "active_outage_test_" + testRunID

	job := jobs.Job{
		ID:          jobID,
		Type:        jobType,
		Payload:     json.RawMessage(`{"task":"active-outage-recovery"}`),
		Status:      "queued",
		MaxAttempts: 3,
	}

	if err := store.Create(context.Background(), job); err != nil {
		t.Fatalf("create test job: %v", err)
	}

	// Worker A: run a handler that remains active until its context is cancelled.
	workerAStore := &claimRecordingStore{
		JobStore:    store,
		claims:      make(chan jobs.Job, 1),
		targetJobID: jobID,
	}

	poolA := NewPool(workerAStore, 1)
	poolA.pollInterval = 50 * time.Millisecond
	poolA.leaseDuration = 2 * time.Second
	poolA.heartbeatInterval = 200 * time.Millisecond
	poolA.jobTimeout = 60 * time.Second

	poolA.Register(jobType, func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		if err := writeMarker(readyFile); err != nil {
			return nil, err
		}

		<-ctx.Done()

		if err := writeMarker(cancelledFile); err != nil {
			return nil, err
		}

		return nil, ctx.Err()
	})

	workerACtx, cancelWorkerA := context.WithCancel(context.Background())
	defer cancelWorkerA()

	workerADone := make(chan struct{})

	go func() {
		defer close(workerADone)
		poolA.Run(workerACtx)
	}()

	var oldClaim jobs.Job

	select {
	case oldClaim = <-workerAStore.claims:
	case <-time.After(15 * time.Second):
		cancelWorkerA()
		t.Fatal("worker A did not claim the job")
	}

	waitForMarker(t, readyFile, 10*time.Second)

	t.Log("Worker A is executing. Stop PostgreSQL now.")
	t.Logf("Waiting for handler cancellation marker: %s", cancelledFile)

	// This blocks until the real PostgreSQL outage causes heartbeat failure.
	waitForMarker(t, cancelledFile, 60*time.Second)

	// Wait until execute() processes the heartbeat error.
	// The cancellation marker can appear slightly earlier.
	heartbeatDeadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(heartbeatDeadline) {
		if poolA.Metrics().HeartbeatErrors >= 1 {
			break
		}

		time.Sleep(50 * time.Millisecond)
	}

	metricsA := poolA.Metrics()

	if metricsA.HeartbeatErrors < 1 {
		cancelWorkerA()
		t.Fatalf(
			"expected heartbeat error after database outage, got %d",
			metricsA.HeartbeatErrors,
		)
	}

	// Stop Worker A's claim loop after its handler has been cancelled.
	cancelWorkerA()

	select {
	case <-workerADone:
	case <-time.After(5 * time.Second):
		t.Fatal("worker A did not stop")
	}

	t.Log("Worker A stopped after heartbeat failure.")
	t.Logf("Restart PostgreSQL, then create this file: %s", continueFile)

	// The operator restarts PostgreSQL before allowing recovery to proceed.
	waitForMarker(t, continueFile, 120*time.Second)

	// Worker B must recover the expired lease.
	workerBStore := &claimRecordingStore{
		JobStore:    store,
		claims:      make(chan jobs.Job, 1),
		targetJobID: jobID,
	}

	poolB := NewPool(workerBStore, 1)
	poolB.pollInterval = 50 * time.Millisecond
	poolB.leaseDuration = 2 * time.Second
	poolB.heartbeatInterval = 200 * time.Millisecond
	poolB.jobTimeout = 20 * time.Second

	releaseWorkerB := make(chan struct{})
	workerBStarted := make(chan struct{}, 1)

	poolB.Register(jobType, func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		select {
		case workerBStarted <- struct{}{}:
		default:
		}

		select {
		case <-releaseWorkerB:
			return json.RawMessage(`{"recovered":true}`), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})

	workerBCtx, cancelWorkerB := context.WithCancel(context.Background())
	defer cancelWorkerB()

	workerBDone := make(chan struct{})
	go func() {
		defer close(workerBDone)
		poolB.Run(workerBCtx)
	}()

	var newClaim jobs.Job

	select {
	case newClaim = <-workerBStore.claims:
	case <-time.After(30 * time.Second):
		t.Fatal("worker B did not reclaim the expired job")
	}

	if newClaim.ID != oldClaim.ID {
		t.Fatalf(
			"worker B claimed unexpected job: expected %s, got %s",
			oldClaim.ID,
			newClaim.ID,
		)
	}

	if newClaim.FencingToken <= oldClaim.FencingToken {
		t.Fatalf(
			"fencing token did not increase: old=%d new=%d",
			oldClaim.FencingToken,
			newClaim.FencingToken,
		)
	}

	// A stale completion from Worker A must be rejected.
	oldWorkerID := fmt.Sprintf("%s/worker-1", poolA.instanceID)

	err = store.Complete(
		context.Background(),
		oldClaim.ID,
		oldWorkerID,
		oldClaim.FencingToken,
		[]byte(`{"stale":true}`),
	)

	if !errors.Is(err, storage.ErrOwnershipLost) {
		t.Fatalf("expected stale completion rejection, got %v", err)
	}

	// Allow Worker B's handler to finish.
	select {
	case <-workerBStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("worker B handler did not start")
	}

	close(releaseWorkerB)

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		saved, err := store.Get(context.Background(), jobID)
		if err == nil && saved.Status == "completed" {
			if saved.FencingToken != newClaim.FencingToken {
				t.Fatalf(
					"unexpected final fencing token: expected %d, got %d",
					newClaim.FencingToken,
					saved.FencingToken,
				)
			}

			if !jsonResultsEqual(
				saved.Result,
				[]byte(`{"recovered":true}`),
			) {
				t.Fatalf("unexpected final result: %s", saved.Result)
			}

			cancelWorkerB()
			select {
			case <-workerBDone:
			case <-time.After(5 * time.Second):
				t.Fatal("worker B did not stop")
			}

			t.Log("Active-job PostgreSQL outage recovery passed.")
			return
		}

		time.Sleep(50 * time.Millisecond)
	}

	saved, _ := store.Get(context.Background(), jobID)
	t.Fatalf("job was not completed by worker B; final job: %+v", saved)
}
