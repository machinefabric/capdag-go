//go:build !windows

package bifaci

import "syscall"

// processExists reports whether pid names a process: one this process may
// not signal still exists.
func processExists(pid int) bool {
	err := syscall.Kill(pid, 0)
	return err == nil || err != syscall.ESRCH
}
