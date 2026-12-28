//go:build !windows

package main

import "os/exec"

type processJob struct{}

func newProcessJob() (*processJob, error) { return &processJob{}, nil }
func (j *processJob) assign(*exec.Cmd) error { return nil }
func (j *processJob) close() {}
func hideWindow(*exec.Cmd) {}
