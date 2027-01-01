//go:build windows

package bifaci

import (
	"os"
	"syscall"
)

// arrived is when versionDir came to be as it is on this machine, in Unix
// seconds, by the file system and not by what the package says: when it was
// made. Nil when the file system does not tell.
func arrived(versionDir string) *int64 {
	info, err := os.Stat(versionDir)
	if err != nil {
		return nil
	}
	held, ok := info.Sys().(*syscall.Win32FileAttributeData)
	if !ok {
		return nil
	}
	seconds := held.CreationTime.Nanoseconds() / 1e9
	return &seconds
}
