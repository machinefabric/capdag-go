//go:build linux

package bifaci

import (
	"os/exec"
	"runtime"
	"sync"
	"syscall"
)

// ownProcessGroup starts cmd's process in a process group of its own.
func ownProcessGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

type spawnRequest struct {
	cmd     *exec.Cmd
	started chan error
}

var (
	spawnRequests = make(chan spawnRequest)
	spawnerOnce   sync.Once
)

// startCartridge starts cmd with SIGKILL as its parent-death signal, from the
// one thread every cartridge is started from. Go's own fork checks, after
// setting the signal, that its parent is still the process that forked it,
// and kills the child when it is not.
func startCartridge(cmd *exec.Cmd) error {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Pdeathsig = syscall.SIGKILL
	spawnerOnce.Do(func() { go spawnCartridges() })
	started := make(chan error, 1)
	spawnRequests <- spawnRequest{cmd: cmd, started: started}
	if err := <-started; err != nil {
		return err
	}
	holdGroup(cmd.Process.Pid)
	return nil
}

// spawnCartridges starts every cartridge, on an OS thread it holds for the
// life of the process: it never unlocks it and never returns, so the thread
// never ends while the host runs.
func spawnCartridges() {
	runtime.LockOSThread()
	for request := range spawnRequests {
		request.started <- request.cmd.Start()
	}
}
