//go:build !windows

package bifaci

import (
	"os/exec"
	"syscall"
)

// stopGroup kills a cartridge started only to be asked who it is, with whatever
// it started itself: its process group is its own (ownProcessGroup). Call it
// before the process is waited for: until then its id is nobody else's.
func stopGroup(cmd *exec.Cmd) {
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
}
