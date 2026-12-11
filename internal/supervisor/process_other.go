//go:build !unix

package supervisor

import (
	"os/exec"
	"syscall"
)

// configureProcessGroup is a no-op on non-Unix platforms.
func configureProcessGroup(cmd *exec.Cmd) {}

// killProcessGroup falls back to signalling only the direct child.
func killProcessGroup(cmd *exec.Cmd, sig syscall.Signal) error {
	if cmd.Process == nil {
		return nil
	}
	return cmd.Process.Signal(sig)
}
