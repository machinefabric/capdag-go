//go:build linux

package bifaci

import "syscall"

// sysPidfdOpen is pidfd_open's number, the same on every Linux architecture.
const sysPidfdOpen = 434

// waitForExitNatively blocks until pid has ended, through a pidfd; false when
// the kernel offers none.
func waitForExitNatively(pid int) bool {
	fd, _, errno := syscall.Syscall(sysPidfdOpen, uintptr(pid), 0, 0)
	if errno != 0 {
		return errno == syscall.ESRCH
	}
	defer syscall.Close(int(fd))
	for {
		var readable syscall.FdSet
		readable.Bits[fd/64] |= 1 << (fd % 64)
		n, err := syscall.Select(int(fd)+1, &readable, nil, nil, nil)
		if n > 0 {
			return true
		}
		if err != nil && err != syscall.EINTR {
			return false
		}
	}
}
