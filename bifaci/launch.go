package bifaci

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

// Interpreters is how a cartridge entry that is a SCRIPT is run.
//
// A scaffolded Python cartridge is `cartridge.py`, and on Unix the shebang
// makes that directly executable. Windows has no shebang: `CreateProcess` — and
// therefore every language's `exec` — refuses a `.py` outright with
//
//	%1 is not a valid Win32 application
//
// so `capdag dev install` could not read a Python project's manifest, and no
// scaffolded Python cartridge could be launched at all on the platform. Naming
// the interpreter is what the shebang was doing; doing it here does it on both.
//
// Keyed by the entry's extension rather than by the language, because the
// callers that need it have a PATH and not a language: `ProjectEntry` finds an
// entry by looking, and what it finds is a filename.
var Interpreters = map[string]string{
	".py": "python3",
	".js": "node",
}

// ExecutableSuffix is what a COMPILED entry is called on this platform.
//
// A scaffolded Rust cartridge declares `target/release/<name>` and Cargo
// writes `target/release/<name>.exe`. Looking for the declared spelling found
// nothing on Windows, so a project that had built perfectly reported that it
// had no entry.
func ExecutableSuffix() string {
	if runtime.GOOS == "windows" {
		return ".exe"
	}
	return ""
}

// Launcher is the command that runs a cartridge entry: the program, and the
// arguments that come before the entry's own.
//
// A compiled entry runs itself. A script entry runs under `interpreter` when
// one is given: the absolute path its install recorded
// (CartridgeJson.Interpreter), which is how a Python cartridge whose runtime is
// in its project's venv runs from any shell and under any host. With none, it
// runs under the interpreter its extension names, found on PATH.
func Launcher(entry string, interpreter string) (string, []string) {
	named, isScript := ScriptInterpreter(entry)
	if !isScript {
		return entry, nil
	}
	if interpreter != "" {
		return interpreter, []string{entry}
	}
	// `python3` is the name everywhere except a Windows install, which ships
	// `python.exe` and no `python3.exe`. Asked in order; the interpreter is
	// still the answer when neither resolves, so the refusal names the
	// interpreter rather than the file.
	if runtime.GOOS == "windows" && named == "python3" {
		for _, candidate := range []string{"python3", "python"} {
			if _, err := exec.LookPath(candidate); err == nil {
				return candidate, []string{entry}
			}
		}
	}
	return named, []string{entry}
}

// ScriptInterpreter is the interpreter a SCRIPT entry's extension names
// (`python3` for a `.py`); false for an entry that is a program itself.
func ScriptInterpreter(entry string) (string, bool) {
	interpreter, isScript := Interpreters[strings.ToLower(filepath.Ext(entry))]
	return interpreter, isScript
}

// PathInterpreter is the absolute path of the interpreter a script entry runs
// under when its install recorded none, as PATH resolves it. Empty for a
// compiled entry, and for a script whose interpreter no PATH directory holds.
func PathInterpreter(entry string) string {
	program, leading := Launcher(entry, "")
	if len(leading) == 0 {
		return ""
	}
	found, err := exec.LookPath(program)
	if err != nil {
		return ""
	}
	absolute, err := filepath.Abs(found)
	if err != nil {
		return ""
	}
	return absolute
}

// Command builds an exec.Cmd that runs a cartridge entry with `arguments`,
// under the interpreter its install recorded when it is a script (see
// Launcher; empty for none).
//
// One place, so every caller that starts a cartridge — reading a manifest,
// probing its caps, hosting it — starts it the same way. They did not: each
// wrote `exec.Command(entry, …)`, and all three were wrong on Windows in the
// same way at once. It tells the cartridge the level this process's default
// logger listens at: the level it sends its log at, as LOG frames
// (cartridge_log.go).
//
// The process is started in a process group of its own (on Windows, with
// CREATE_NEW_PROCESS_GROUP): a terminal's Ctrl-C, Ctrl-\ and hangup go to the
// terminal's foreground group, which is its host's, and reach only the host.
// The host turns a Ctrl-C into the run's stop, which reaches the cartridge
// through the protocol. Its stdin, stdout and stderr are pipes to the host,
// never the terminal, so a cartridge in a background group is never stopped
// for reading or writing it.
func Command(entry string, interpreter string, arguments ...string) *exec.Cmd {
	program, leading := Launcher(entry, interpreter)
	cmd := exec.Command(program, append(leading, arguments...)...)
	cmd.Env = CartridgeEnv()
	ownProcessGroup(cmd)
	return cmd
}

// HostPidEnv is the variable a host names its own process id in, for each
// cartridge it starts. The cartridge's runtime watches that process and, when
// it ends, stops as it does when its stdin closes (docs 13.1). A cartridge
// run from a command line, with no host, has no such variable and watches
// nothing.
const HostPidEnv = "CAPDAG_HOST_PID"

// StartCartridge starts cmd (one Command made, with its pipes set) so that
// the cartridge does not outlive this process:
//
//   - it is told this process's id in HostPidEnv, which its runtime watches;
//   - on Linux, the kernel sends it SIGKILL when the thread that started it
//     ends (Pdeathsig). That is the thread's death, not the process's, so
//     every cartridge is started from one OS thread locked for the life of
//     this process. A host that ended before the setting took hold is seen
//     in the child, which then does not run;
//   - on Windows, it is put in one job object this process holds, made to end
//     every process in it when its last handle closes: when this process
//     ends, however it ends, Windows ends the cartridge.
func StartCartridge(cmd *exec.Cmd) error {
	prefix := HostPidEnv + "="
	env := make([]string, 0, len(cmd.Env)+1)
	for _, entry := range cmd.Env {
		if !strings.HasPrefix(entry, prefix) {
			env = append(env, entry)
		}
	}
	cmd.Env = append(env, prefix+strconv.Itoa(os.Getpid()))
	return startCartridge(cmd)
}

// endCartridge ends a cartridge's process at once, one StartCartridge started,
// and with it every process it left in its group (on Windows, in the job object of
// its own): one of those may hold its output or its stderr open, and would outlive
// it. On Unix one that has left the group goes on, so nothing waits for an end of a
// pipe without a limit.
func endCartridge(process *os.Process) error {
	endGroup(process.Pid)
	return process.Kill()
}
