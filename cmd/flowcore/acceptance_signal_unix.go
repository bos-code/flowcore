//go:build integration && !windows

package main

import (
	"os/exec"
	"syscall"
)

func prepareInterruptibleProcess(_ *exec.Cmd) {}

func sendGracefulInterrupt(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	return cmd.Process.Signal(syscall.SIGINT)
}
