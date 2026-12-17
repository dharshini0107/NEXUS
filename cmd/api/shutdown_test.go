package main

import (
	"testing"
	"time"
)

func TestWaitForWorkerShutdownReturnsWhenDone(t *testing.T) {
	workerDone := make(chan struct{})
	close(workerDone)

	err := waitForWorkerShutdown(workerDone, time.Second)
	if err != nil {
		t.Fatalf("expected successful shutdown, got: %v", err)
	}
}

func TestWaitForWorkerShutdownTimesOut(t *testing.T) {
	workerDone := make(chan struct{})

	err := waitForWorkerShutdown(workerDone, 20*time.Millisecond)
	if err == nil {
		t.Fatal("expected worker shutdown timeout")
	}

	// The simulated worker eventually exits.
	close(workerDone)
}
