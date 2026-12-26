package bifaci

// A hosted cartridge's life against its host's (docs 13.1, 14.1): it is in a
// process group of its own, so a terminal's interrupt reaches only the host;
// it ends when its stdin closes, whatever its handlers are reading; and it
// ends when its host is killed, even with its stdin held open. (mirrors the
// reference's tests/cartridge_lifecycle.rs)
//
// The host is this test binary started again in a role (lifecycleRoleEnv,
// read by TestMain): the test signals and kills that process, never its own
// group. The cartridge is this test binary too, running the runtime.

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"testing"
	"time"

	cborlib "github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/require"
)

// lifecycleRoleEnv makes this test binary a host or a cartridge (TestMain).
const lifecycleRoleEnv = "CAPDAG_TEST_LIFECYCLE_ROLE"

const lifecycleDrainCap = `cap:in="media:enc=utf8;chunk-stream";test-drain;out="media:void"`

const lifecycleFloodCap = `cap:in="media:void";test-flood;out="media:enc=utf8;flood"`

const lifecycleManifest = `{"name":"LifecycleCartridge","version":"1.0.0","channel":"release","registry_url":null,"description":"A cartridge whose handlers read their input whole, or write without end","cap_groups":[{"name":"default","caps":[{"urn":"cap:in=\"media:void\";test-flood;out=\"media:enc=utf8;flood\"","title":"Flood","aliases":["flood"],"outputs":[{"media_urn":"media:enc=utf8;flood","name":"output","output_description":"Bytes without end"}]},{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"The input data, unchanged"}]},{"urn":"cap:in=\"media:enc=utf8;chunk-stream\";test-drain;out=\"media:void\"","title":"Drain","aliases":["drain"],"args":[{"media_urn":"media:enc=utf8;chunk-stream","name":"input","required":true,"is_sequence":true,"sources":[{"stdin":"media:enc=utf8;chunk-stream"}]}]}]}]}`

// playLifecycleRole plays role: "cartridge", "host-interrupted" or
// "host-killed". Its result is the process's exit status.
func playLifecycleRole(role string) int {
	os.Unsetenv(lifecycleRoleEnv)
	switch role {
	case "cartridge":
		// Under a host: no arguments.
		os.Args = os.Args[:1]
		runtime, err := NewCartridgeRuntime([]byte(lifecycleManifest))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		// Reads its input whole, with no stop condition.
		runtime.Register(lifecycleDrainCap, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			for range frames {
			}
			return nil
		})
		// Writes without end, until a write fails.
		runtime.Register(lifecycleFloodCap, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			for range frames {
			}
			block := []byte(strings.Repeat("f", 1024))
			for {
				if err := emitter.EmitCbor(block); err != nil {
					return nil
				}
			}
		})
		if err := runtime.Run(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 3
		}
		return 0
	case "host-interrupted", "host-killed":
		return playHost(role)
	}
	fmt.Fprintf(os.Stderr, "%s names no role: %s\n", lifecycleRoleEnv, role)
	return 2
}

// playHost starts this binary as a cartridge, as every capdag host does, says
// so, and waits.
func playHost(role string) int {
	cartridge := Command(os.Args[0], "")
	cartridge.Env = append(cartridge.Env, lifecycleRoleEnv+"=cartridge")
	stdinRead, stdinWrite, err := os.Pipe()
	if err != nil {
		return 4
	}
	cartridge.Stdin = stdinRead
	if _, err := cartridge.StdoutPipe(); err != nil {
		return 4
	}
	if err := StartCartridge(cartridge); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 5
	}
	stdinRead.Close()
	switch role {
	case "host-interrupted":
		// A handler, not an ignored signal, which the cartridge would inherit:
		// the host lives through the interrupt as a CLI host does.
		signal.Notify(make(chan os.Signal, 1), os.Interrupt)
		fmt.Printf("ready %d\n", cartridge.Process.Pid)
		// Until the test closes this host's stdin. Then the host says, by its
		// exit status, whether its cartridge was still running: it alone can
		// tell (a cartridge that died is its zombie until it collects it).
		_, _ = io.Copy(io.Discard, os.Stdin)
		if childEnded(cartridge.Process.Pid) {
			fmt.Fprintln(os.Stderr, "the cartridge ended while its host ran")
			return 1
		}
		_ = cartridge.Process.Kill()
		_ = cartridge.Wait()
	case "host-killed":
		// The cartridge's stdin is held open by another process, so its
		// closing cannot end the cartridge: only the backstop can.
		var holder *exec.Cmd
		if isWindows() {
			holder = exec.Command("ping", "-n", "120", "127.0.0.1")
		} else {
			holder = exec.Command("sleep", "120")
		}
		holder.Stdin = stdinWrite
		if err := holder.Start(); err != nil {
			return 6
		}
		fmt.Printf("ready %d %d\n", cartridge.Process.Pid, holder.Process.Pid)
		time.Sleep(120 * time.Second)
	}
	return 0
}

// startLifecycleHost starts this binary as a host playing role, in a process
// group of its own; the pids it says once its cartridge runs.
func startLifecycleHost(t *testing.T, role string) (*exec.Cmd, io.WriteCloser, []int) {
	t.Helper()
	host := exec.Command(os.Args[0])
	host.Env = append(os.Environ(), lifecycleRoleEnv+"="+role)
	ownProcessGroup(host)
	hostStdin, err := host.StdinPipe()
	require.NoError(t, err)
	hostStdout, err := host.StdoutPipe()
	require.NoError(t, err)
	host.Stderr = os.Stderr
	require.NoError(t, host.Start())
	line, err := bufio.NewReader(hostStdout).ReadString('\n')
	require.NoError(t, err, "the host says it is ready")
	fields := strings.Fields(line)
	require.Equal(t, "ready", fields[0], "the host says it is ready: %q", line)
	pids := make([]int, 0, len(fields)-1)
	for _, field := range fields[1:] {
		pid, err := strconv.Atoi(field)
		require.NoError(t, err)
		pids = append(pids, pid)
	}
	return host, hostStdin, pids
}

// endsWithin waits up to limit for pid to end; whether it did.
func endsWithin(pid int, limit time.Duration) bool {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if !processRunning(pid) {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return !processRunning(pid)
}

// endProcess ends a process this test started, by its pid.
func endProcess(pid int) {
	if process, err := os.FindProcess(pid); err == nil {
		_ = process.Kill()
	}
}

// TEST7492: a cartridge whose host is killed ends within 5 s, though its stdin
// is held open: by the parent-death signal on Linux, the watch of its host on
// macOS, and the job object on Windows.
func Test7492_ACartridgeEndsWhenItsHostIsKilled(t *testing.T) {
	host, _, pids := startLifecycleHost(t, "host-killed")
	cartridge, holder := pids[0], pids[1]
	// Its runtime is watching by now: the watch starts before its handshake.
	time.Sleep(500 * time.Millisecond)
	require.True(t, processRunning(cartridge), "the cartridge runs while its host does")
	require.NoError(t, host.Process.Kill())
	_ = host.Wait()
	ended := endsWithin(cartridge, 5*time.Second)
	endProcess(holder)
	if !ended {
		endProcess(cartridge)
	}
	require.True(t, ended, "the cartridge outlived its killed host by 5 s")
}

// TEST7491: a cartridge whose handler reads its input whole while the host
// streams a feed into it, with no end, exits within 3 s of its stdin closing,
// with status 0: the handler's input ends and it returns.
func Test7491_AHandlerReadingAFeedWholeDoesNotOutliveStdin(t *testing.T) {
	child, stdin, stdout, _, writer := startLifecycleCartridge(t)

	rid := NewMessageIdRandom()
	seq := NewSeqAssigner()
	send := func(frame *Frame) {
		seq.Assign(frame)
		require.NoError(t, writer.WriteFrame(frame))
	}
	sequence := true
	send(NewReq(rid, lifecycleDrainCap, nil, "application/cbor"))
	send(NewStreamStartUnbounded(rid, "input", "media:enc=utf8;chunk-stream", &sequence))
	for index := uint64(0); index < 3; index++ {
		payload, err := cborlib.Marshal([]byte(strings.Repeat("x", 16)))
		require.NoError(t, err)
		send(NewChunk(rid, "input", index, payload, index, ComputeChecksum(payload)))
	}
	// The runtime takes the request before it sees its stdin end (frames are
	// taken in order); the pause lets the handler be reading when it does.
	time.Sleep(500 * time.Millisecond)
	go func() { _, _ = io.Copy(io.Discard, stdout) }()
	closeStdinAndExpectExit(t, child, stdin)
}

// TEST12926: a cartridge whose handler is writing output its host grants no
// more credit for exits within 3 s of its stdin closing, with status 0: the
// writer waiting for credit is released and the handler returns.
func Test12926_AHandlerWaitingForCreditDoesNotOutliveStdin(t *testing.T) {
	child, stdin, stdout, reader, writer := startLifecycleCartridge(t)
	rid := NewMessageIdRandom()
	seq := NewSeqAssigner()
	for _, frame := range []*Frame{NewReq(rid, lifecycleFloodCap, nil, "application/cbor"), NewEnd(rid, nil)} {
		seq.Assign(frame)
		require.NoError(t, writer.WriteFrame(frame))
	}
	// The output comes until its credit is spent; no credit is granted.
	sawChunk := false
	deadline := time.Now().Add(10 * time.Second)
	for !sawChunk && time.Now().Before(deadline) {
		frame, err := reader.ReadFrame()
		require.NoError(t, err, "the cartridge's frames read")
		sawChunk = frame.FrameType == FrameTypeChunk
	}
	require.True(t, sawChunk, "the handler writes")
	go func() { _, _ = io.Copy(io.Discard, stdout) }()
	// Its credit is spent by now, and it waits for more.
	time.Sleep(500 * time.Millisecond)
	closeStdinAndExpectExit(t, child, stdin)
}

// startLifecycleCartridge starts this binary as this test's own cartridge,
// shakes hands and sends the host's policy (a runtime serves no routed
// request before it).
func startLifecycleCartridge(t *testing.T) (*exec.Cmd, io.WriteCloser, io.ReadCloser, *FrameReader, *FrameWriter) {
	t.Helper()
	child := exec.Command(os.Args[0])
	child.Env = append(os.Environ(), lifecycleRoleEnv+"=cartridge")
	stdin, err := child.StdinPipe()
	require.NoError(t, err)
	stdout, err := child.StdoutPipe()
	require.NoError(t, err)
	child.Stderr = os.Stderr
	require.NoError(t, child.Start())
	reader := NewFrameReader(stdout)
	writer := NewFrameWriter(stdin)
	_, _, _, err = HandshakeInitiate(reader, writer)
	require.NoError(t, err, "the cartridge shakes hands")
	require.NoError(t, writer.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyOffline})))
	return child, stdin, stdout, reader, writer
}

// closeStdinAndExpectExit closes the cartridge's stdin and holds it to
// exiting with status 0 within 3 s. Whatever it still writes is read by the
// caller, as a host that closed its side reads to the end.
func closeStdinAndExpectExit(t *testing.T, child *exec.Cmd, stdin io.WriteCloser) {
	t.Helper()
	require.NoError(t, stdin.Close())
	exited := make(chan error, 1)
	go func() { exited <- child.Wait() }()
	select {
	case err := <-exited:
		require.NoError(t, err, "it exits with status 0")
	case <-time.After(3 * time.Second):
		_ = child.Process.Kill()
		<-exited
		t.Fatal("the cartridge outlived its closed stdin by 3 s")
	}
}
