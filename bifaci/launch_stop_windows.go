package bifaci

import "os/exec"

// stopGroup kills a cartridge started only to be asked who it is. What it
// started itself ends with the host, whose job object it is in.
func stopGroup(cmd *exec.Cmd) {
	_ = cmd.Process.Kill()
}
