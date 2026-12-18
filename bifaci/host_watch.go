package bifaci

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// The watch a hosted cartridge keeps on its host (docs 13.1, "When the host
// goes").
//
// A host names its process id in HostPidEnv for every cartridge it starts
// (StartCartridge). The cartridge's runtime watches that process and, when it
// ends, stops as it does when its stdin closes. That is what ends a cartridge
// whose host was killed or crashed without closing its stdin cleanly.
//
// How the process is watched, by system: on Linux a pidfd, readable when the
// process ends; on macOS and the BSDs kqueue with EVFILT_PROC/NOTE_EXIT; on
// Windows OpenProcess and WaitForSingleObject; where the system refuses those
// (an old kernel, a sandbox), a poll of the process every second. A cartridge
// started from a command line has no host and no variable, and watches
// nothing. (mirrors the reference's bifaci::host_watch)

// hostPollInterval is how often the fallback poll asks whether the host is
// still running.
const hostPollInterval = time.Second

// HostPidFromEnv is the host process this cartridge was started by, as
// HostPidEnv names it; ok is false when it names none (a cartridge run from a
// command line). An error names the variable when its value is no process id.
func HostPidFromEnv() (pid int, ok bool, err error) {
	text, present := os.LookupEnv(HostPidEnv)
	if !present {
		return 0, false, nil
	}
	pid, parseErr := strconv.Atoi(text)
	if parseErr != nil || pid <= 0 || strconv.Itoa(pid) != text {
		return 0, false, fmt.Errorf("%s must be the host's process id, a positive whole number; it is %q", HostPidEnv, text)
	}
	return pid, true, nil
}

// WatchHost calls ended once the process pid has ended, from a goroutine of
// its own. A process that has already ended is reported at once.
func WatchHost(pid int, ended func()) {
	go func() {
		if !waitForExitNatively(pid) {
			for processExists(pid) {
				time.Sleep(hostPollInterval)
			}
		}
		ended()
	}()
}
