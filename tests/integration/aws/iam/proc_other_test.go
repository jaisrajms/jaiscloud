//go:build !linux

package iam_test

import (
	"os/exec"
	"syscall"
)

func configureChildProcess(cmd *exec.Cmd) {}

func signalChildProcess(cmd *exec.Cmd, sig syscall.Signal) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	return cmd.Process.Signal(sig)
}
