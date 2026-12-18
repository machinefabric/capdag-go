//go:build windows

package bifaci

import "syscall"

const (
	processSynchronize             = 0x00100000
	processQueryLimitedInformation = 0x1000
	stillActive                    = 259
	errorInvalidParameter          = syscall.Errno(87)
)

// waitForExitNatively blocks until pid has ended; false when it cannot be
// opened to wait on.
func waitForExitNatively(pid int) bool {
	process, err := syscall.OpenProcess(processSynchronize, false, uint32(pid))
	if err != nil {
		// No process has this id: it has ended.
		return err == errorInvalidParameter
	}
	defer syscall.CloseHandle(process)
	waited, err := syscall.WaitForSingleObject(process, syscall.INFINITE)
	return err == nil && waited == syscall.WAIT_OBJECT_0
}

// processExists reports whether pid names a running process.
func processExists(pid int) bool {
	process, err := syscall.OpenProcess(processQueryLimitedInformation, false, uint32(pid))
	if err != nil {
		return err == syscall.ERROR_ACCESS_DENIED
	}
	defer syscall.CloseHandle(process)
	var code uint32
	if err := syscall.GetExitCodeProcess(process, &code); err != nil {
		return true
	}
	return code == stillActive
}
