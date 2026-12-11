//go:build windows

package cachefile

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"unsafe"
)

var procSetFileInformationByHandle = syscall.NewLazyDLL("kernel32.dll").NewProc("SetFileInformationByHandle")

const (
	// accessDelete is the DELETE access right a rename needs on its source.
	accessDelete = 0x00010000
	// fileRenameInfoEx is FILE_INFO_BY_HANDLE_CLASS FileRenameInfoEx.
	fileRenameInfoEx = 22
	// winbase.h's FILE_RENAME_FLAG_REPLACE_IF_EXISTS and
	// FILE_RENAME_FLAG_POSIX_SEMANTICS (Windows 10 1709 and later).
	renameReplaceIfExists = 0x1
	renamePosixSemantics  = 0x2

	errorSharingViolation syscall.Errno = 32
	errorNotSupported     syscall.Errno = 50
	errorInvalidParameter syscall.Errno = 87
)

// fileRenameInfo is FILE_RENAME_INFO: the flags (a union with
// ReplaceIfExists), the root directory, the name's length in bytes, and the
// name, which runs on past the struct.
type fileRenameInfo struct {
	Flags          uint32
	RootDirectory  syscall.Handle
	FileNameLength uint32
	FileName       [1]uint16
}

// replace renames from over to in one step: a rename with POSIX semantics on
// a handle to from, which passes the name to from the file it names to from
// at once, while other handles to the replaced file go on reading it.
func replace(from, to string) error {
	source, err := syscall.UTF16PtrFromString(from)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: from, New: to, Err: err}
	}
	handle, err := syscall.CreateFile(source, accessDelete,
		syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE,
		nil, syscall.OPEN_EXISTING, 0, 0)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: from, New: to, Err: err}
	}
	defer syscall.CloseHandle(handle)
	target, err := filepath.Abs(to)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: from, New: to, Err: err}
	}
	// The name with its terminating NUL.
	name, err := syscall.UTF16FromString(target)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: from, New: to, Err: err}
	}
	nameAt := unsafe.Offsetof(fileRenameInfo{}.FileName)
	size := nameAt + uintptr(len(name))*2
	// uint64s keep the buffer aligned for the struct's handle field.
	buffer := make([]uint64, (size+7)/8)
	info := (*fileRenameInfo)(unsafe.Pointer(&buffer[0]))
	info.Flags = renameReplaceIfExists | renamePosixSemantics
	info.FileNameLength = uint32((len(name) - 1) * 2)
	copy(unsafe.Slice(&info.FileName[0], len(name)), name)
	renamed, _, callErr := procSetFileInformationByHandle.Call(
		uintptr(handle), fileRenameInfoEx, uintptr(unsafe.Pointer(info)), size)
	runtime.KeepAlive(buffer)
	if renamed != 0 {
		return nil
	}
	if errors.Is(callErr, errorInvalidParameter) || errors.Is(callErr, errorNotSupported) {
		return fmt.Errorf("the file system holding %s cannot replace a file in one step "+
			"(it has no POSIX rename): keep the capdag cache on NTFS (%v)", to, callErr)
	}
	return &os.LinkError{Op: "rename", Old: from, New: to, Err: callErr}
}

// heldByAnother reports whether a refused rename is another program holding
// the entry open without sharing it for deletion: "Access is denied" or a
// sharing violation.
func heldByAnother(err error) bool {
	return errors.Is(err, syscall.ERROR_ACCESS_DENIED) || errors.Is(err, errorSharingViolation)
}
