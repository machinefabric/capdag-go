//go:build windows

package bifaci

import (
	"os/exec"
	"testing"
	"time"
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
