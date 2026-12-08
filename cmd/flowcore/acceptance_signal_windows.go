//go:build integration && windows

package main

import (
	"fmt"
	"os/exec"
	"syscall"
)

var (
	kernel32DLL                  = syscall.NewLazyDLL("kernel32.dll")
	procGenerateConsoleCtrlEvent = kernel32DLL.NewProc("GenerateConsoleCtrlEvent")
)

func prepareInterruptibleProcess(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{
		CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP,
	}
}

func sendGracefulInterrupt(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	// CTRL_BREAK_EVENT (1) delivered to the child's process group maps to
	// os.Interrupt in Go's runtime signal handler without affecting the test runner.
	r1, _, err := procGenerateConsoleCtrlEvent.Call(uintptr(syscall.CTRL_BREAK_EVENT), uintptr(cmd.Process.Pid))
	if r1 == 0 {
		return fmt.Errorf("GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, %d): %w", cmd.Process.Pid, err)
	}
	return nil
}
