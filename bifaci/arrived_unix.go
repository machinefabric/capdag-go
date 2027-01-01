//go:build !windows && !linux

package bifaci

import (
	"os"
	"syscall"
)

// arrived is when versionDir came to be as it is on this machine, in Unix
// seconds, by the file system and not by what the package says: when the
// directory last changed, which no installer can set. Nil when the file system does not tell.
func arrived(versionDir string) *int64 {
	info, err := os.Stat(versionDir)
	if err != nil {
		return nil
	}
	held, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil
	}
	seconds := int64(held.Ctimespec.Sec)
	return &seconds
}
