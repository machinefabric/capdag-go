package bifaci

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/machinefabric/capdag-go/standard"
	"github.com/stretchr/testify/require"
)

// A stand-in is a cartridge a test installs: a launcher in a folder of its own,
// which notes that it was started, and this test binary, which the launcher starts.
// The binary takes the steps the folder's "steps" lists, one a line, and then plays
// the cartridge:
//
//	sleep <seconds>     waits
//	await <path>        waits until the path is there
//	hang                is alive and does no more, longer than any test waits
//	stubborn            hangs, and heeds no request to end
//	exit <code>         ends
//	say <words>         writes to stderr
//	need <path>         ends with 3 unless the path is there
//	log <path>          writes a line that is never the same to a file
//	calls <path>        writes such a line at every call it answers from then on
//	leave <where> <what> <file>
//	                    leaves a process running, whose id it writes to the file:
//	                    in its "group" or "away" from it, where the system has a
//	                    way out of it, holding its "out", its "err", "both" or "none"
//	# <words>           nothing: it makes the folder's bytes others

const (
	// standInEnv is how the cartridge is played: "serves" answers every call with
	// what it is sent, "garbles" greets and then echoes something else, "mute"
	// greets and answers nothing. "left" is a process a stand-in left.
	standInEnv      = "CAPDAG_TEST_STAND_IN"
	standInStepsEnv = "CAPDAG_TEST_STAND_IN_STEPS"
)

// standInEntry is the launcher, by the name that its system starts.
var standInEntry = map[bool]string{false: "cart", true: "cart.cmd"}[runtime.GOOS == "windows"]

// pace is how many times longer than here what a test waits for, and what a
// stand-in does, may take: a Windows guest starts a process slowly.
var pace = map[bool]time.Duration{false: 1, true: 4}[runtime.GOOS == "windows"]

const standInManifest = `{"name":"standin","version":"1.0.0","channel":"release","registry_url":null,"description":"Stands in","cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"The input data, unchanged"}]}]}]}`

// placeStandIn writes a stand-in in dir that takes steps before it plays how, and
// gives its entry.
func placeStandIn(t *testing.T, dir, steps, how string) string {
	t.Helper()
	binary, err := os.Executable()
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	stepsFile := filepath.Join(dir, "steps")
	require.NoError(t, os.WriteFile(stepsFile, []byte(steps), 0o644))
	launcher := fmt.Sprintf("#!/bin/sh\necho started >> '%s.starts'\n%s='%s' %s=%s exec '%s'\n", dir, standInStepsEnv, stepsFile, standInEnv, how, binary)
	if runtime.GOOS == "windows" {
		// One line, so that nothing more is read of a launcher that was replaced.
		launcher = fmt.Sprintf("@(echo started>>\"%s.starts\") & set \"%s=%s\" & set \"%s=%s\" & \"%s\"\r\n", dir, standInStepsEnv, stepsFile, standInEnv, how, binary)
	}
	entry := filepath.Join(dir, standInEntry)
	require.NoError(t, os.WriteFile(entry, []byte(launcher), 0o755))
	return entry
}

// timesStarted is how many times the cartridge in dir was started.
func timesStarted(dir string) int {
	starts, err := os.ReadFile(dir + ".starts")
	if err != nil {
		return 0
	}
	return strings.Count(string(starts), "started")
}

// requireEnded waits until the process a stand-in left, by the file its id is in,
// has ended.
func requireEnded(t *testing.T, file string) {
	t.Helper()
	said, err := os.ReadFile(file)
	require.NoError(t, err)
	left, err := strconv.Atoi(string(said))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return !processExists(left) }, 5*pace*time.Second, 20*time.Millisecond, "what a cartridge left ends with it")
}

// playStandIn is this binary being a stand-in.
func playStandIn(how string) int {
	if how == "left" {
		time.Sleep(30 * pace * time.Second)
		return 0
	}
	steps, err := os.ReadFile(os.Getenv(standInStepsEnv))
	if err != nil {
		fmt.Fprintln(os.Stderr, "the steps:", err)
		return 2
	}
	for _, line := range strings.Split(string(steps), "\n") {
		if code, ends := takeStep(line); ends {
			return code
		}
	}

	reader, writer := NewFrameReader(os.Stdin), NewFrameWriter(os.Stdout)
	pools := PoolStates{standard.CapIdentity: PoolState{}, PoolAll: PoolState{}}
	limits, err := HandshakeAccept(reader, writer, []byte(standInManifest), pools)
	if err != nil {
		fmt.Fprintln(os.Stderr, "the handshake:", err)
		return 2
	}
	reader.SetLimits(limits)
	writer.SetLimits(limits)
	var call *Frame
	var body []byte
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			return 0
		}
		switch frame.FrameType {
		case FrameTypeReq:
			call, body = frame, nil
		case FrameTypeChunk:
			body = append(body, frame.Payload...)
		case FrameTypeEnd:
			if how == "mute" {
				continue
			}
			if callsFile != "" {
				if err := writeLine(callsFile); err != nil {
					fmt.Fprintln(os.Stderr, "the calls:", err)
					return 2
				}
			}
			if how == "garbles" {
				body = []byte{0x43, 'n', 'o', 't'}
			}
			for _, answer := range []*Frame{
				NewStreamStart(call.Id, "answer", "media:", nil),
				NewChunk(call.Id, "answer", 0, body, 0, ComputeChecksum(body)),
				NewStreamEnd(call.Id, "answer", 1),
				NewEnd(call.Id, nil),
			} {
				answer.RoutingId = call.RoutingId
				if writer.WriteFrame(answer) != nil {
					return 0
				}
			}
		}
	}
}

// callsFile is where a stand-in writes a line at every call; empty for nowhere.
var callsFile string

// writeLine writes a line that is never the same to a file.
func writeLine(path string) error {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = fmt.Fprintln(file, time.Now().UnixNano(), os.Getpid())
	return err
}

// takeStep takes one step; ends says that it is the last, with the exit code.
func takeStep(line string) (code int, ends bool) {
	step, with, _ := strings.Cut(line, " ")
	failed := func(err error) (int, bool) {
		fmt.Fprintf(os.Stderr, "the step '%s': %v\n", line, err)
		return 2, true
	}
	switch step {
	case "", "#":
	case "sleep":
		seconds, err := strconv.ParseFloat(with, 64)
		if err != nil {
			return failed(err)
		}
		time.Sleep(pace * time.Duration(seconds*float64(time.Second)))
	case "await":
		for {
			if _, err := os.Stat(with); err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	case "stubborn", "hang":
		if step == "stubborn" {
			signal.Ignore()
		}
		time.Sleep(30 * pace * time.Second)
		return 0, true
	case "exit":
		code, err := strconv.Atoi(with)
		if err != nil {
			return failed(err)
		}
		return code, true
	case "say":
		fmt.Fprintln(os.Stderr, with)
	case "need":
		if _, err := os.Stat(with); err != nil {
			return 3, true
		}
	case "log":
		if err := writeLine(with); err != nil {
			return failed(err)
		}
	case "calls":
		callsFile = with
	case "leave":
		parts := strings.SplitN(with, " ", 3)
		left := exec.Command(os.Args[0])
		left.Env = append(os.Environ(), standInEnv+"=left")
		if parts[0] == "away" {
			leaveGroup(left)
		}
		if parts[1] == "out" || parts[1] == "both" {
			left.Stdout = os.Stdout
		}
		if parts[1] == "err" || parts[1] == "both" {
			left.Stderr = os.Stderr
		}
		if err := left.Start(); err != nil {
			return failed(err)
		}
		if err := os.WriteFile(parts[2], []byte(strconv.Itoa(left.Process.Pid)), 0o644); err != nil {
			return failed(err)
		}
	default:
		return failed(io.ErrUnexpectedEOF)
	}
	return 0, false
}
