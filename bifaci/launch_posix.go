//go:build !windows

package bifaci

import (
	"errors"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

var (
	ownGroupsMu sync.Mutex
	// ownGroups are the ids of the process groups of the cartridges that are not
	// ended. Each is the id of the process that leads it, and nobody else's as long as
	// that is not collected: it is ended, and leaves this, before.
	ownGroups = map[int]struct{}{}
	// killGroup ends every process of a group.
	killGroup = func(leader int) { _ = syscall.Kill(-leader, syscall.SIGKILL) }
)

// holdGroup knows the process group that a cartridge was started in, and leads.
func holdGroup(leader int) {
	ownGroupsMu.Lock()
	defer ownGroupsMu.Unlock()
	ownGroups[leader] = struct{}{}
}

// endGroup ends what is left of the process group of a cartridge, its leader
// included, once: a second time the id may be another's. It is called before the
// leader is collected.
func endGroup(leader int) {
	ownGroupsMu.Lock()
	defer ownGroupsMu.Unlock()
	if _, held := ownGroups[leader]; held {
		delete(ownGroups, leader)
		killGroup(leader)
	}
}

// exitOf waits until a process this one started has exited, and leaves it to be
// collected.
func exitOf(pid int) error {
	const byPid = 1 // P_PID
	for {
		// A siginfo_t, of 128 bytes at most: its signal, an errno, and how it ended.
		var said [32]int32
		_, _, errno := syscall.Syscall6(syscall.SYS_WAITID, byPid, uintptr(pid), uintptr(unsafe.Pointer(&said)),
			syscall.WEXITED|syscall.WNOWAIT, 0, 0)
		if errno != 0 && !errors.Is(errno, syscall.EINTR) {
			return errno
		}
		const exited, dumped = 1, 3 // CLD_EXITED, CLD_KILLED, CLD_DUMPED
		if code := said[2]; errno == 0 && code >= exited && code <= dumped {
			return nil
		}
		// macOS says so of one that is stopped, too.
		time.Sleep(10 * time.Millisecond)
	}
}
