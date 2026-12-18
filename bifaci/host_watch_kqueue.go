//go:build darwin || freebsd || netbsd || openbsd || dragonfly

package bifaci

import "syscall"

// waitForExitNatively blocks until pid has ended, through kqueue; false when
// the system refuses to watch it.
func waitForExitNatively(pid int) bool {
	queue, err := syscall.Kqueue()
	if err != nil {
		return false
	}
	defer syscall.Close(queue)
	var change syscall.Kevent_t
	syscall.SetKevent(&change, pid, syscall.EVFILT_PROC, syscall.EV_ADD|syscall.EV_ONESHOT)
	change.Fflags = syscall.NOTE_EXIT
	events := make([]syscall.Kevent_t, 1)
	for {
		n, err := syscall.Kevent(queue, []syscall.Kevent_t{change}, events, nil)
		if err == syscall.EINTR {
			continue
		}
		if err == syscall.ESRCH {
			return true
		}
		if err != nil {
			return false
		}
		if n > 0 && events[0].Flags&syscall.EV_ERROR != 0 {
			return syscall.Errno(events[0].Data) == syscall.ESRCH
		}
		return n > 0
	}
}
