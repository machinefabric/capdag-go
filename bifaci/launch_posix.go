//go:build !windows

package bifaci

import "syscall"

// endGroup ends what is left of the process group that the process leader was
// started in, and leads.
func endGroup(leader int) {
	_ = syscall.Kill(-leader, syscall.SIGKILL)
}
