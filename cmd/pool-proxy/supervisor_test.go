package main

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func TestSupervisor_RestartsExitedChildAndStopsOnCancel(t *testing.T) {
	job, err := newProcessJob()
	if err != nil {
		t.Fatalf("newProcessJob failed: %v", err)
	}
	defer job.close()

	cmd := []string{"sh", "-c", "exit 0"}
	if runtime.GOOS == "windows" {
		cmd = []string{"cmd.exe", "/c", "exit 0"}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var starts atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		superviseWorker(ctx, WorkerConfig{
			Name:                "fast-exit",
			Cmd:                 cmd,
			RestartDelaySeconds: 1,
		}, job, func() {
			if starts.Add(1) >= 2 {
				cancel()
			}
		})
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatalf("supervisor did not restart and stop in time (starts=%d)", starts.Load())
	}

	if starts.Load() < 2 {
		t.Fatalf("expected at least 2 starts, got %d", starts.Load())
	}
}
