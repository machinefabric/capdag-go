//go:build !linux

package bifaci

import (
	"os"
	"runtime"
	"testing"
)

// withFileModesEnforced runs fn where the kernel holds it to every file's
// mode. An ordinary user is always held to them. Root reads a file whatever
// its mode, and only Linux lets one thread of a process give that up (see
// file_modes_linux_test.go), so here a test that needs a mode to deny a read
// cannot mean anything as root and is refused rather than passed.
// (os.Geteuid is -1 on Windows, whose tests of file modes skip before this.)
func withFileModesEnforced(t *testing.T, fn func()) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Fatalf("this test cannot mean anything as root on %s: root reads a file whatever its mode; run the suite as an ordinary user", runtime.GOOS)
	}
	fn()
}
