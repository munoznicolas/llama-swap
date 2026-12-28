package main

import (
	"context"
	"log"
	"os/exec"
	"sync"
	"time"
)

const defaultRestartDelay = 5 * time.Second

// StartSupervisedWorkers launches and supervises any worker that defines a Cmd.
// Children are attached to the OS job object (on Windows) and automatically
// restarted after RestartDelaySeconds if they exit unexpectedly.
func StartSupervisedWorkers(ctx context.Context, workers []WorkerConfig, job *processJob) *sync.WaitGroup {
	var wg sync.WaitGroup
	for _, wc := range workers {
		if len(wc.Cmd) == 0 {
			continue
		}
		wg.Add(1)
		go func(wc WorkerConfig) {
			defer wg.Done()
			superviseWorker(ctx, wc, job, nil)
		}(wc)
	}
	return &wg
}

func superviseWorker(ctx context.Context, wc WorkerConfig, job *processJob, onStart func()) {
	delay := defaultRestartDelay
	if wc.RestartDelaySeconds > 0 {
		delay = time.Duration(wc.RestartDelaySeconds) * time.Second
	}

	for {
		if ctx.Err() != nil {
			return
		}

		cmd := exec.CommandContext(ctx, wc.Cmd[0], wc.Cmd[1:]...)
		hideWindow(cmd)

		if err := cmd.Start(); err != nil {
			log.Printf("supervisor[%s]: failed to start %q: %v", wc.Name, wc.Cmd[0], err)
		} else {
			if err := job.assign(cmd); err != nil {
				log.Printf("supervisor[%s]: failed to assign child pid %d to job: %v", wc.Name, cmd.Process.Pid, err)
			}
			if onStart != nil {
				onStart()
			}
			log.Printf("supervisor[%s]: started pid %d (%s)", wc.Name, cmd.Process.Pid, wc.Cmd[0])
			err = cmd.Wait()
			if ctx.Err() != nil {
				return
			}
			log.Printf("supervisor[%s]: exited (%v), restarting in %s", wc.Name, err, delay)
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
