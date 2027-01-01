//go:build !windows && !linux

package bifaci

import (
	"os/exec"
	"syscall"
)

// ownProcessGroup starts cmd's process in a process group of its own.
func ownProcessGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

// startCartridge starts cmd. This system has no parent-death signal: the
// cartridge's runtime watches its host (HostPidEnv).
func startCartridge(cmd *exec.Cmd) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	holdGroup(cmd.Process.Pid)
	return nil
}
