//go:build linux

package bifaci

import (
	"fmt"
	"runtime"
	"syscall"
	"testing"
	"unsafe"
)

// The capability ABI of capget(2)/capset(2), version 3: a header naming the
// thread, then two 32-bit words of each set.
const (
	linuxCapabilityVersion3 = 0x20080522
	capDacOverride          = 1
	capDacReadSearch        = 2
)

type capUserHeader struct {
	version uint32
	pid     int32
}

type capUserData struct {
	effective   uint32
	permitted   uint32
	inheritable uint32
}

// withFileModesEnforced runs fn on an OS thread of its own whose effective
// capabilities lack CAP_DAC_OVERRIDE and CAP_DAC_READ_SEARCH, so the kernel
// holds that thread to every file's mode whoever the process runs as. Root
// reads and searches past a file's mode only through those two capabilities;
// without them a mode that denies a read denies it to root as it does to any
// other user. An ordinary user holds neither, so for it the drop changes
// nothing and the denial is the same.
//
// capset(2) with pid 0 changes only the calling thread. The goroutine stays
// locked to that thread and never unlocks it, so the thread ends with the
// goroutine and nothing else ever runs on it without the capabilities.
func withFileModesEnforced(t *testing.T, fn func()) {
	t.Helper()
	failed := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		header := capUserHeader{version: linuxCapabilityVersion3}
		var data [2]capUserData
		if _, _, errno := syscall.RawSyscall(syscall.SYS_CAPGET,
			uintptr(unsafe.Pointer(&header)), uintptr(unsafe.Pointer(&data[0])), 0); errno != 0 {
			failed <- fmt.Errorf("capget on this thread: %w", errno)
			return
		}
		data[0].effective &^= 1<<capDacOverride | 1<<capDacReadSearch
		if _, _, errno := syscall.RawSyscall(syscall.SYS_CAPSET,
			uintptr(unsafe.Pointer(&header)), uintptr(unsafe.Pointer(&data[0])), 0); errno != 0 {
			failed <- fmt.Errorf("capset dropping CAP_DAC_OVERRIDE and CAP_DAC_READ_SEARCH: %w", errno)
			return
		}
		fn()
		failed <- nil
	}()
	if err := <-failed; err != nil {
		t.Fatalf("file modes could not be enforced on a thread of this test: %v", err)
	}
}
