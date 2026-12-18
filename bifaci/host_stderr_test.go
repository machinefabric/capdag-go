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
	"testing"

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
	assert.Equal(t, "SPAWN_FAILED", err.ErrorCode())
	assert.Contains(t, err.ErrorMessage(), "handshake failed")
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
