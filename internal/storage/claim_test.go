package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
)

func TestConcurrentWorkersDoNotClaimSameJob(t *testing.T) {
	ctx := context.Background()

	store, err := OpenSQLite(
		filepath.Join(t.TempDir(), "nexus.db"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	const jobCount = 30
	const workerCount = 10

	for i := 0; i < jobCount; i++ {
		job := jobs.Job{
			ID:        fmt.Sprintf("job-%03d", i),
			Type:      "test",
			Payload:   json.RawMessage(`{"test":true}`),
			Status:    "queued",
			CreatedAt: time.Now().UTC().Add(time.Duration(i) * time.Millisecond),
		}

		if err := store.Create(ctx, job); err != nil {
			t.Fatal(err)
		}
	}

	claimed := make(chan string, jobCount)
	errs := make(chan error, workerCount)

	var wg sync.WaitGroup

	for i := 0; i < workerCount; i++ {
		wg.Add(1)

		go func(workerNumber int) {
			defer wg.Done()

			workerID := fmt.Sprintf("worker-%d", workerNumber)

			for {
				job, err := store.ClaimNext(ctx, workerID, 30*time.Second)

				if errors.Is(err, ErrNoJobs) {
					return
				}

				if err != nil {
					errs <- err
					return
				}

				claimed <- job.ID
			}
		}(i)
	}

	wg.Wait()
	close(claimed)
	close(errs)

	for err := range errs {
		t.Errorf("worker claim failed: %v", err)
	}

	seen := make(map[string]bool)

	for id := range claimed {
		if seen[id] {
			t.Errorf("job claimed more than once: %s", id)
		}
		seen[id] = true
	}

	if len(seen) != jobCount {
		t.Errorf("expected %d claimed jobs, got %d",
			jobCount, len(seen))
	}
}
