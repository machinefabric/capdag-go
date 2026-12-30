package bifaci

import (
	"bytes"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dyingCartridgeEnv makes this test binary a cartridge (TestMain) whose one
// cap ends its process as a native library's abort would, saying so on
// stderr.
const dyingCartridgeEnv = "CAPDAG_TEST_DYING_CARTRIDGE"

const dyingCap = `cap:in="media:void";test-die;out="media:void"`

const dyingManifest = `{"name":"dier","version":"1.0.0","channel":"release","registry_url":null,"description":"Dies","cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"The input data, unchanged"}]},{"urn":"cap:in=\"media:void\";test-die;out=\"media:void\"","title":"Die","aliases":["die"]}]}]}`

func TestMain(m *testing.M) {
	if role := os.Getenv(lifecycleRoleEnv); role != "" {
		os.Exit(playLifecycleRole(role))
	}
	if os.Getenv(dyingCartridgeEnv) != "" {
		os.Exit(runDyingCartridge())
	}
	if how := os.Getenv(dieHowVariable); how != "" {
		os.Unsetenv(dieHowVariable)
		dieMidFrame(how)
	}
	os.Exit(m.Run())
}

func runDyingCartridge() int {
	// Under a host: no arguments.
	os.Args = os.Args[:1]
	runtime, err := NewCartridgeRuntime([]byte(dyingManifest))
	if err != nil {
		return 2
	}
	runtime.Register(dyingCap, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
		fmt.Fprintln(os.Stderr, "the native library aborted")
		os.Exit(101)
		return nil
	})
	if err := runtime.Run(); err != nil {
		return 3
	}
	return 0
}

// lockedBuffer is a buffer slog handlers on several goroutines write to.
type lockedBuffer struct {
	lock sync.Mutex
	buf  bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.lock.Lock()
	defer b.lock.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.lock.Lock()
	defer b.lock.Unlock()
	return b.buf.String()
}

// registerScript registers a cartridge whose entry is a shell script with
// body, handling capUrn.
func registerScript(t *testing.T, host *CartridgeHost, name, body, capUrn string) {
	t.Helper()
	entry := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(entry, []byte("#!/bin/sh\n"+body), 0o755))
	host.RegisterCartridge(entry, name, "1.0", CartridgeChannelRelease, nil, capGroupsFromURNs(t, capUrn))
}

// firstErr sends host one REQ for capUrn, addressed to its one cartridge and
// stamped with the XID a relay switch gives it, and returns the ERR it
// answers.
func firstErr(t *testing.T, host *CartridgeHost, capUrn string) *Frame {
	t.Helper()
	target := addressOf(t, host, 0)
	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()
	defer relayRead.Close()
	defer relayWrite.Close()
	answered := make(chan *Frame, 1)
	go func() {
		defer close(answered)
		writer := NewFrameWriter(engineWrite)
		id := NewMessageIdRandom()
		xid := NewMessageIdFromUint(1)
		req := NewReq(id, capUrn, []byte{}, "application/cbor")
		target.Stamp(req)
		req.RoutingId = &xid
		end := NewEnd(id, nil)
		end.RoutingId = &xid
		writer.WriteFrame(req)
		writer.WriteFrame(end)
		reader := NewFrameReader(engineRead)
		for {
			frame, err := reader.ReadFrame()
			if err != nil {
				break
			}
			if frame.FrameType == FrameTypeErr {
				answered <- frame
				break
			}
		}
		engineWrite.Close()
		engineRead.Close()
	}()
	runErr := host.Run(relayRead, relayWrite, nil)
	// A host that stops before it answers ends the engine's read too.
	relayRead.Close()
	relayWrite.Close()
	frame := <-answered
	require.NotNil(t, frame, "the host answers the request (it stopped with: %v)", runErr)
	return frame
}

// TEST8083: what a cartridge writes on stderr is logged at debug as it comes,
// and a start that fails its handshake quotes it: here a cartridge that says
// why on stderr and exits before its HELLO.
func Test8083_AFailedHandshakeQuotesTheCartridgesStderr(t *testing.T) {
	logged := &lockedBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logged, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(previous)

	host := newTestHost()
	registerScript(t, host, "broken", "echo 'the model file is missing' >&2\nexit 3\n", "cap:broken")
	err := firstErr(t, host, "cap:broken")
	require.NotNil(t, err, "the host answers the request")
	assert.Equal(t, "CARTRIDGE_UNAVAILABLE", err.ErrorCode())
	assert.Contains(t, err.ErrorMessage(), "HELLO failed")
	assert.Contains(t, err.ErrorMessage(), "stderr:\nthe model file is missing", "the failure quotes what the cartridge wrote")
	debug := false
	for _, line := range strings.Split(logged.String(), "\n") {
		debug = debug || (strings.Contains(line, "level=DEBUG") && strings.Contains(line, "the model file is missing"))
	}
	assert.True(t, debug, "each line is logged at debug as it comes: %s", logged.String())
}

// TEST8084: a cartridge that dies while it handles a request is reported with
// what it wrote on stderr as it went: here one that ends its process as a
// native library's abort would.
func Test8084_ACartridgesDeathQuotesItsStderr(t *testing.T) {
	self, err := os.Executable()
	require.NoError(t, err)
	host := newTestHost()
	registerScript(t, host, "dier", fmt.Sprintf("%s=1 exec '%s'\n", dyingCartridgeEnv, self), dyingCap)
	died := firstErr(t, host, dyingCap)
	require.NotNil(t, died, "the host answers the request")
	assert.Equal(t, "CARTRIDGE_DIED", died.ErrorCode())
	assert.Contains(t, died.ErrorMessage(), "the native library aborted", "the death quotes the cartridge's stderr")
}

// TEST25066: a cartridge being started holds nothing else up. While one that
// never greets its host is waited for, a request to another is answered; and
// when the host ends, the one being started ends with it.
func Test25066_a_cartridge_being_started_holds_no_other_request_up(t *testing.T) {
	host := newTestHost()
	registerScript(t, host, "silentcartridge", "exec sleep 300\n", "cap:silent")
	registerScript(t, host, "endingcartridge", "exit 3\n", "cap:ending")
	targets := []CartridgeAddress{addressOf(t, host, 0), addressOf(t, host, 1)}
	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()
	running := make(chan error, 1)
	go func() { running <- host.Run(relayRead, relayWrite, func() []byte { return nil }) }()
	answered := make(chan *Frame, 2)
	go func() {
		reader := NewFrameReader(engineRead)
		for {
			frame, err := reader.ReadFrame()
			if err != nil {
				return
			}
			if frame.FrameType == FrameTypeErr {
				answered <- frame
			}
		}
	}()
	writer := NewFrameWriter(engineWrite)
	ids := []MessageId{NewMessageIdRandom(), NewMessageIdRandom()}
	for n, capUrn := range []string{"cap:silent", "cap:ending"} {
		req := NewReq(ids[n], capUrn, []byte{}, "application/cbor")
		targets[n].Stamp(req)
		xid := NewMessageIdFromUint(uint64(n + 1))
		req.RoutingId = &xid
		require.NoError(t, writer.WriteFrame(req))
	}
	select {
	case frame := <-answered:
		assert.True(t, frame.Id.Equals(ids[1]), "the silent one's own request goes on waiting")
	case <-time.After(10 * time.Second):
		t.Fatal("the second request is answered while the first cartridge is waited for")
	}

	// Its process, once it was spawned: the start is still waited for.
	var process *os.Process
	require.Eventually(t, func() bool {
		host.mu.Lock()
		defer host.mu.Unlock()
		if cmd := host.cartridges[0].cmd; cmd != nil {
			process = cmd.Process
		}
		return process != nil
	}, 5*time.Second, 5*time.Millisecond)
	engineWrite.Close()
	select {
	case err := <-running:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("a host whose relay has closed does not wait for a start")
	}
	// Collected by the start itself, which its end ends.
	assert.Eventually(t, func() bool { return process.Signal(syscall.Signal(0)) != nil }, 5*time.Second, 10*time.Millisecond,
		"the one being started ended with its host")
}

// TEST1714: a cartridge that ends while it starts, before it greets its host,
// is said to have: the request that started it is answered
// CARTRIDGE_UNAVAILABLE with how the process ended and what it wrote on
// stderr, and the failure is recorded against the cartridge and advertised.
func Test1714_ACartridgeThatEndsWhileStartingAnswersItsRequestWithHow(t *testing.T) {
	host := newTestHost()
	registerScript(t, host, "endingcartridge", "echo 'the model file is missing' >&2\nexit 3\n", "cap:ending")
	answer := firstErr(t, host, "cap:ending")
	require.NotNil(t, answer, "the request that started it is answered")
	assert.Equal(t, "CARTRIDGE_UNAVAILABLE", answer.ErrorCode())
	assert.Contains(t, answer.ErrorMessage(), "ended while starting (exit code 3)", "how it ended is said")
	assert.Contains(t, answer.ErrorMessage(), "stderr:\nthe model file is missing", "what it wrote is quoted")
	advertised := host.buildInstalledCartridgeIdentities()
	require.Len(t, advertised, 1)
	require.NotNil(t, advertised[0].AttachmentError, "the failure is advertised")
	assert.Equal(t, CartridgeAttachmentErrorKindHandshakeFailed, advertised[0].AttachmentError.Kind)
	assert.Equal(t, answer.ErrorMessage(), advertised[0].AttachmentError.Message, "the inventory says what the request was told")
}
