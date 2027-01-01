//go:build windows

package bifaci

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// leaveGroup does nothing: no process leaves a job object here.
func leaveGroup(*exec.Cmd) {}

// slowToItsJobs has this host take long to put each cartridge in its job objects.
func slowToItsJobs(t *testing.T) {
	put := putInJobs
	putInJobs = func(pid int) error {
		time.Sleep(time.Second)
		return put(pid)
	}
	t.Cleanup(func() { putInJobs = put })
}

// unwritable has the file of greetings in a folder replaced by none until what it
// returns is called: it is held open.
func unwritable(t *testing.T, folder string) func() {
	t.Helper()
	held, err := os.Open(filepath.Join(folder, GreetingsFile))
	require.NoError(t, err)
	t.Cleanup(func() { held.Close() })
	return func() { require.NoError(t, held.Close()) }
}
