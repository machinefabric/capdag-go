//go:build !windows

package bifaci

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// leaveGroup has cmd's process leave the process group it is started in.
func leaveGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
}

// slowToItsJobs is for Windows: a process is in its group here as it begins.
func slowToItsJobs(*testing.T) {}

// unwritable has no file in a folder written until what it returns is called.
func unwritable(t *testing.T, folder string) func() {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root writes in every folder")
	}
	require.NoError(t, os.Chmod(folder, 0o555))
	writable := func() { require.NoError(t, os.Chmod(folder, 0o755)) }
	t.Cleanup(writable)
	return writable
}

// TEST25326: what a cartridge leaves in its process group is ended before the
// cartridge itself is collected, and never after, when the id of both may be
// another's: where it fails to start, where it is probed, where its host lets it go,
// and where it ends by itself.
func Test25326_a_process_group_is_ended_before_its_leader_is_collected(t *testing.T) {
	kill := killGroup
	hold := func(with func(int)) {
		ownGroupsMu.Lock()
		defer ownGroupsMu.Unlock()
		killGroup = with
	}
	t.Cleanup(func() { hold(kill) })
	killed := make(chan error, 100)
	hold(func(leader int) {
		// One that is not collected has its id still, ended or not.
		killed <- syscall.Kill(leader, 0)
		kill(leader)
	})
	left := filepath.Join(t.TempDir(), "left")
	leaves := "leave group none " + left
	start := func(steps string) startOutcome {
		t.Helper()
		_ = os.Remove(left)
		return startWithin(startSpec{path: standInSpec(t, "cart", leaves+steps, "serves").EntryPoint}, &cartridgeStart{}, 10*pace*time.Second)
	}
	ends := func(what string) {
		t.Helper()
		requireEnded(t, left)
		require.Len(t, killed, 1, "%s: once", what)
		assert.NoError(t, <-killed, "%s: before it is collected", what)
	}

	require.NotNil(t, start("\nexit 3").refused)
	ends("it fails to start")

	_ = os.Remove(left)
	_, err := probeWithin(standInSpec(t, "cart", leaves, "serves").EntryPoint, "", 10*pace*time.Second)
	require.NoError(t, err)
	ends("it is probed")

	outcome := start("")
	require.Nil(t, outcome.refused)
	outcome.process.discard()
	ends("its host lets it go")

	outcome = start("")
	require.Nil(t, outcome.refused)
	process := outcome.process.cmd.Process
	require.NoError(t, process.Signal(syscall.SIGTERM))
	end := awaitExit(process, 10*pace*time.Second)
	assert.Equal(t, processExited, end.kind, end.err)
	ends("it ends by itself")
	_ = endCartridge(process)
	assert.Empty(t, killed, "never after")
}
