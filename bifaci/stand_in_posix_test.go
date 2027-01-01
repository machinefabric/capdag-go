//go:build !windows

package bifaci

import (
	"os/exec"
	"syscall"
	"testing"
)

// leaveGroup has cmd's process leave the process group it is started in.
func leaveGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
}

// slowToItsJobs is for Windows: a process is in its group here as it begins.
func slowToItsJobs(*testing.T) {}
