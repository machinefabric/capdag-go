//go:build windows

package bifaci

func isWindows() bool { return true }

// processRunning reports whether pid names a running process.
func processRunning(pid int) bool {
	return processExists(pid)
}

// childEnded reports, without waiting, whether pid — a child of this
// process — has ended.
func childEnded(pid int) bool {
	return !processExists(pid)
}
