//go:build !windows

package cachefile

import "os"

// replace renames from over to in one step: rename(2).
func replace(from, to string) error {
	return os.Rename(from, to)
}

// heldByAnother reports whether a refused rename is another program holding
// the entry: never on Unix, where nothing that has a file open holds up its
// replacement.
func heldByAnother(error) bool {
	return false
}
