//go:build !windows

package bifaci

import (
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func isWindows() bool { return false }

// processRunning reports whether pid names a running process (on Linux, a
// zombie is not one).
func processRunning(pid int) bool {
	if !processExists(pid) {
		return false
	}
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return true
	}
	text := string(stat)
	rest := text[strings.LastIndex(text, ")")+1:]
	fields := strings.Fields(rest)
	return len(fields) == 0 || fields[0] != "Z"
}

// TEST7490: a terminal's interrupt goes to its foreground process group, the
// host's: the host lives through it, and so does its cartridge, which is in a
// group of its own and is not sent it.
func Test7490_AnInterruptToTheHostsGroupDoesNotReachItsCartridge(t *testing.T) {
	host, hostStdin, pids := startLifecycleHost(t, "host-interrupted")
	cartridge := pids[0]
	require.NoError(t, syscall.Kill(-host.Process.Pid, syscall.SIGINT), "the interrupt is sent to the host's group")
	time.Sleep(500 * time.Millisecond)
	hostRanOn := !childEnded(host.Process.Pid)
	_ = hostStdin.Close()
	err := host.Wait()
	if processRunning(cartridge) {
		endProcess(cartridge)
	}
	require.True(t, hostRanOn, "the host lives through the interrupt")
	require.NoError(t, err, "the cartridge was sent the interrupt meant for its host's terminal, which ended it: it is in its host's process group")
}

// childEnded reports, without waiting, whether pid — a child of this
// process — has ended, collecting it if it has.
func childEnded(pid int) bool {
	var status syscall.WaitStatus
	waited, err := syscall.Wait4(pid, &status, syscall.WNOHANG, nil)
	return err == nil && waited == pid
}
