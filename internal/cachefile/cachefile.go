// Package cachefile writes a file of a cache that several processes share.
//
// capdag keeps a cache on disk that every capdag process on a machine reads
// and writes at once: the fabric definition cache (package fabric). It
// replaces an entry whole: it is written to a temporary file in the folder it
// belongs in and renamed over the entry in one step, so a reader opening the
// entry finds the old entry or the new one, never part of one and never none.
// A temporary file is named `.<entry>.<pid>-<n>.tmp`; one a killed writer
// left behind is never read as an entry.
//
// How the rename is one step differs by platform:
//
//   - Unix: rename(2) swaps the name from the old file to the new one
//     atomically, whatever else has the old file open.
//   - Windows: the temporary file is renamed over the entry with POSIX
//     semantics (SetFileInformationByHandle with FileRenameInfoEx and
//     FILE_RENAME_FLAG_POSIX_SEMANTICS | FILE_RENAME_FLAG_REPLACE_IF_EXISTS):
//     the name passes from the old file to the new one in one step, and a
//     reader that has the old file open goes on reading it. os.Rename there is
//     MoveFileExW, which deletes the old file and then renames, so a reader
//     opening the entry meanwhile is refused with "Access is denied" (the old
//     file pending deletion) or finds no entry at all. A file system that has
//     no POSIX rename (FAT, some network shares) is refused with an error
//     naming the file. A reader that does not share the entry for deletion
//     (os.Open does not) makes the rename be refused while it holds the
//     entry, and the writer asks again for a short bound before reporting the
//     refusal.
//
// Matches Rust: capdag::cache_file
package cachefile

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"time"
)

// CapdagRoot is the folder every capdag cache lives under: `capdag` in the
// operating system's cache folder (`%LOCALAPPDATA%` on Windows, else
// `$XDG_CACHE_HOME`, else `~/.cache`).
func CapdagRoot() (string, error) {
	var base string
	if runtime.GOOS == "windows" {
		base = os.Getenv("LOCALAPPDATA")
	} else {
		base = os.Getenv("XDG_CACHE_HOME")
	}
	if base == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("cannot determine the home directory for the cache root: %v", err)
		}
		base = filepath.Join(home, ".cache")
	}
	return filepath.Join(base, "capdag"), nil
}

// temporaryFiles tells apart the temporary files one process writes at once.
var temporaryFiles atomic.Uint64

// IsTemporary reports whether fileName is a temporary file WriteAtomically
// writes, or one left behind when its writer was killed: never an entry.
func IsTemporary(fileName string) bool {
	return strings.HasPrefix(fileName, ".") && strings.HasSuffix(fileName, ".tmp")
}

// WriteAtomically puts data at path whole: written to a temporary file beside
// it, then renamed over it. A reader opening path meanwhile reads what was
// there before, or data, never part of them. The folder is made when missing.
// The error names the file.
func WriteAtomically(path string, data []byte) error {
	folder := filepath.Dir(path)
	if err := os.MkdirAll(folder, 0o755); err != nil {
		return fmt.Errorf("failed to create the cache folder %s: %v", folder, err)
	}
	temporary := filepath.Join(folder, fmt.Sprintf(".%s.%d-%d.tmp",
		filepath.Base(path), os.Getpid(), temporaryFiles.Add(1)-1))
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		_ = os.Remove(temporary)
		return fmt.Errorf("failed to write the cache file %s: %v", temporary, err)
	}
	if err := renameOver(temporary, path); err != nil {
		_ = os.Remove(temporary)
		return fmt.Errorf("failed to put the cache file %s in place: %v", path, err)
	}
	return nil
}

// How many times a refused rename is asked again, and how long apart: half a
// second in all, far longer than any reader holds an entry.
const (
	renameAttempts = 50
	renamePause    = 10 * time.Millisecond
)

// renameOver renames from over to, replacing it in one step (replace).
//
// On Windows the rename is refused while a reader that does not share the
// entry for deletion has it open; that is a peer reading the same definition,
// so the rename is asked again for a short bound, after which the refusal is
// reported as it stands.
func renameOver(from, to string) error {
	for attempts := 0; ; attempts++ {
		err := replace(from, to)
		if err != nil && heldByAnother(err) && attempts < renameAttempts {
			time.Sleep(renamePause)
			continue
		}
		return err
	}
}
