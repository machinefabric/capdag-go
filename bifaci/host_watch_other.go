//go:build !linux && !windows && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly

package bifaci

// waitForExitNatively: this system offers no way to wait on another process;
// the watch polls.
func waitForExitNatively(pid int) bool {
	return false
}
