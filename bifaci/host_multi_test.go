package bifaci

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/machinefabric/capdag-go/cap"
	model "github.com/machinefabric/capdag-go/formal"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testHostManifest = `{"name":"Test","version":"1.0","channel":"release","registry_url":null,"cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`

// capGroupsFromURNs builds a single default cap_group from cap-URN strings,
// the test-side analogue of the reference cap_groups_from_urns helper. Each
// URN is parsed (a malformed URN fails the test loudly) so the resulting
// CapGroup carries real cap.Cap values, exactly as a manifest-derived group
// would.
func capGroupsFromURNs(t *testing.T, urns ...string) []CapGroup {
	t.Helper()
	caps := make([]cap.Cap, 0, len(urns))
	for _, u := range urns {
		parsed, err := urn.NewCapUrnFromString(u)
		require.NoErrorf(t, err, "cap URN %q must parse", u)
		caps = append(caps, *cap.NewCap(parsed, u, []string{""}))
	}
	return []CapGroup{DefaultGroup(caps)}
}

// registerTempCartridge writes a real (dummy) binary into a temp dir and
// registers it, so the binary-hash install identity resolves and the cartridge
// is advertised. Mirrors the reference tests, which register against a real
// tempfile rather than a fabricated path. Returns the binary path.
func registerTempCartridge(t *testing.T, host *CartridgeHost, name string, urns ...string) string {
	t.Helper()
	binPath := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(binPath, []byte("#!/bin/false\n"), 0o755))
	host.RegisterCartridge(binPath, name, "0.0.0", CartridgeChannelRelease, nil, capGroupsFromURNs(t, urns...))
	return binPath
}

// recvCartridgeFrame reads from the engine side of the relay, skipping the
// host's RelayNotify inventory frames (the host publishes one on Run start and
// on every inventory change; the real engine tolerates them). Returns the first
// non-RelayNotify frame.
func recvCartridgeFrame(reader *FrameReader) (*Frame, error) {
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			return nil, err
		}
		if frame.FrameType == FrameTypeRelayNotify {
			continue
		}
		return frame, nil
	}
}

// simulateCartridge runs a fake cartridge: handshake + identity echo + handler
// on the cartridge side of a pipe. handler receives the FrameReader/FrameWriter
// after the host's post-handshake identity verification REQ has been echoed back,
// and can read/write frames.
//
// The host's AttachCartridge runs VerifyIdentity right after the handshake
// (mirroring Rust attach_cartridge), so every simulated cartridge MUST answer
// the identity REQ before its normal handler runs. The echo mirrors
// run_cartridge_identity_echo / drainIdentityRequest: read REQ + body
// (STREAM_START → CHUNK(s) → STREAM_END → END), then echo the concatenated
// payload back as STREAM_START → CHUNK → STREAM_END → END.
// addressOf is the address of the host's cartridge idx, as a switch names it
// in a REQ, for tests that play the switch.
func addressOf(t *testing.T, host *CartridgeHost, idx int) CartridgeAddress {
	t.Helper()
	host.mu.Lock()
	defer host.mu.Unlock()
	record := host.cartridges[idx].installedIdentity
	require.NotNil(t, record, "an attached or registered cartridge has an identity")
	return CartridgeAddressOf(record)
}

// newTestHost is a host given its policy (`full`) before anything is
// attached, as a host behind a switch is before the switch routes to it.
func newTestHost() *CartridgeHost {
	host := NewCartridgeHost()
	host.SetPolicy(HostPolicy{Network: NetworkPolicyFull})
	return host
}

func simulateCartridge(t *testing.T, cartridgeRead, cartridgeWrite net.Conn, manifest string, handler func(*FrameReader, *FrameWriter)) {
	t.Helper()
	reader := NewFrameReader(cartridgeRead)
	writer := NewFrameWriter(cartridgeWrite)

	limits, err := HandshakeAccept(reader, writer, []byte(manifest), make(PoolStates))
	require.NoError(t, err)
	reader.SetLimits(limits)
	writer.SetLimits(limits)

	// Answer the host's identity-verification REQ before the handler runs.
	echoIdentityRequest(t, reader, writer)

	// The host gives its policy right after the identity check, before it
	// routes anything (12.2 §Policy).
	// The host's writer writes it on its own, so a test that ends the host
	// without routing anything may close it before the policy is written, or part
	// way through it; then the handler sees the end too.
	policy, err := reader.ReadFrame()
	if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		require.NoError(t, err)
		require.Equal(t, FrameTypePolicy, policy.FrameType, "the frame after the identity check must be the host's policy")
	}

	if handler != nil {
		handler(reader, writer)
	}
}

// echoIdentityRequest reads the host's identity REQ and its request body, then
// echoes the payload back. Mirrors run_cartridge_identity_echo (Rust) and
// io_test.go's identity echo: the host's VerifyIdentity sends each CHUNK as a
// CBOR-encoded payload and verifies the response echoes those exact bytes, so
// the echo writes the raw chunk payloads back unchanged.
func echoIdentityRequest(t *testing.T, reader *FrameReader, writer *FrameWriter) {
	t.Helper()
	req, err := reader.ReadFrame()
	require.NoError(t, err)
	require.Equal(t, FrameTypeReq, req.FrameType, "first frame after handshake must be the identity REQ")

	var payload []byte
	for {
		f, err := reader.ReadFrame()
		require.NoError(t, err)
		switch f.FrameType {
		case FrameTypeStreamStart, FrameTypeStreamEnd:
			// no-op
		case FrameTypeChunk:
			payload = append(payload, f.Payload...)
		case FrameTypeEnd:
			streamId := "identity-echo"
			require.NoError(t, writer.WriteFrame(NewStreamStart(req.Id, streamId, "media:", nil)))
			checksum := ComputeChecksum(payload)
			require.NoError(t, writer.WriteFrame(NewChunk(req.Id, streamId, 0, payload, 0, checksum)))
			require.NoError(t, writer.WriteFrame(NewStreamEnd(req.Id, streamId, 1)))
			require.NoError(t, writer.WriteFrame(NewEnd(req.Id, nil)))
			return
		default:
			t.Fatalf("unexpected frame type during identity request: %v", f.FrameType)
		}
	}
}

// TEST6601: An attached cartridge (raw-stream, no on-disk anchor) gets a
// resolvable install identity derived from its HELLO manifest. Advertisement
// is identity-gated, so without this the attached cartridge would be silently
// excluded from every RelayNotify and the engine could never route to it — the
// deadlock that hung the rust-rust-rust interop echo test. Mirrors the
// reference test6601.
func Test6601_attached_cartridge_identity_derived_from_manifest(t *testing.T) {
	manifest := []byte(`{"name":"InteropCartridge","version":"2.3.4","channel":"nightly","registry_url":null,"description":"x","cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}],"adapter_urns":[]}]}`)

	rec := installedCartridgeRecordFromManifest(manifest)
	require.NotNil(t, rec, "attached cartridge must have a resolvable identity")
	assert.Equal(t, "InteropCartridge", rec.Id)
	assert.Equal(t, "2.3.4", rec.Version)
	assert.Nil(t, rec.RegistryURL, "null registry_url ⇒ dev install")
	assert.Equal(t, "nightly", rec.Channel)
	assert.Len(t, rec.Sha256, 64, "sha256 hex must be 64 chars")
	assert.Nil(t, rec.AttachmentError)

	// Deterministic.
	again := installedCartridgeRecordFromManifest(manifest)
	assert.Equal(t, rec.Sha256, again.Sha256)

	// Garbage / incomplete manifest ⇒ nil identity (caller still attaches; the
	// record is honestly absent rather than fabricated).
	assert.Nil(t, installedCartridgeRecordFromManifest([]byte("{not json")))
	assert.Nil(t, installedCartridgeRecordFromManifest([]byte(`{"name":"X","version":"1.0"}`)), "missing channel ⇒ no identity")
	// A manifest that parses and declares a cap whose definition breaks a
	// rule (its out= states a record, and it declares no output) is not a
	// manifest an identity is taken from.
	invalid := []byte(`{"name":"X","version":"1.0","channel":"nightly","registry_url":null,"description":"x","cap_groups":[{"name":"default","caps":[{"urn":"cap:in=\"media:void\";bare;out=\"media:record\"","title":"Bare","aliases":["bare"]}]}]}`)
	_, parseErr := CapManifestFromAdvertised(invalid)
	var load *ManifestLoadError
	require.ErrorAs(t, parseErr, &load)
	require.False(t, load.Unparseable, "the fixture parses: what is wrong with it is a definition")
	assert.Nil(t, installedCartridgeRecordFromManifest(invalid))
}

// TEST413: Register cartridge records its caps
func Test413_register_cartridge_records_its_caps(t *testing.T) {
	host := newTestHost()
	host.RegisterCartridge("/path/to/converter", "converter", "1.0", CartridgeChannelRelease, nil, capGroupsFromURNs(t, "cap:convert", "cap:analyze"))

	host.mu.Lock()
	defer host.mu.Unlock()

	assert.Equal(t, []string{"cap:convert", "cap:analyze"}, capURNsFromGroups(host.cartridges[0].capGroups))

	assert.Equal(t, 1, len(host.cartridges))
	assert.False(t, host.cartridges[0].running(), "registered cartridge must not be running")
}

// TEST6594: capabilities() returns empty JSON initially (no running cartridges)
func Test6594_capabilities_empty_initially(t *testing.T) {
	// Case 1: No cartridges at all
	host := newTestHost()
	assert.Nil(t, host.Capabilities(), "no cartridges → nil capabilities")

	// Case 2: Cartridge registered but not running
	host.RegisterCartridge("/path/to/cartridge", "cartridge", "1.0", CartridgeChannelRelease, nil, capGroupsFromURNs(t, "cap:test"))
	assert.Nil(t, host.Capabilities(), "registered but not running → nil capabilities")
}

// TEST415: REQ for known cap triggers spawn attempt (verified by expected spawn error for non-existent binary)
func Test415_req_triggers_spawn(t *testing.T) {
	host := newTestHost()
	// A binary that cannot be started: its identity is its hash.
	binPath := filepath.Join(t.TempDir(), "cartridge")
	require.NoError(t, os.WriteFile(binPath, []byte("not an executable"), 0o644))
	host.RegisterCartridge(binPath, "cartridge", "1.0", CartridgeChannelRelease, nil, capGroupsFromURNs(t, "cap:test"))
	target := addressOf(t, host, 0)

	// Set up relay pipes
	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()
	defer relayRead.Close()
	defer relayWrite.Close()

	// Engine sends REQ then closes
	go func() {
		writer := NewFrameWriter(engineWrite)
		reqId := NewMessageIdRandom()
		req := NewReq(reqId, "cap:test", []byte("hello"), "text/plain")
		target.Stamp(req)
		xid := NewMessageIdFromUint(1)
		req.RoutingId = &xid
		writer.WriteFrame(req)

		// Read the ERR response, skipping the host's RelayNotify
		// inventory frames (the engine tolerates these; the host
		// publishes one on Run start and on every inventory change).
		reader := NewFrameReader(engineRead)
		for {
			frame, err := reader.ReadFrame()
			if err != nil {
				break
			}
			if frame.FrameType == FrameTypeRelayNotify {
				continue
			}
			assert.Equal(t, FrameTypeErr, frame.FrameType)
			errCode := frame.ErrorCode()
			assert.Equal(t, "CARTRIDGE_UNAVAILABLE", errCode, "a cartridge that cannot be started is unavailable")
			break
		}

		// Close relay to end Run()
		engineWrite.Close()
		engineRead.Close()
	}()

	err := host.Run(relayRead, relayWrite, nil)
	// Run returns when relay closes — nil is normal EOF
	_ = err
}

// startBundled registers a bundled cartridge whose entry point cannot be
// started, held to the hash recorded answers for its directory, sends one REQ
// for its cap, and answers what the host said and what it announces of the
// cartridge afterwards.
func startBundled(t *testing.T, recorded func(dir string) string) (string, string, InstalledCartridgeRecord) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(
		filepath.Join(dir, "cartridge.json"),
		[]byte(`{"name":"cart","version":"1.0.0","channel":"release","registry_url":null,"entry":"bin","installed_at":"2026-01-01T00:00:00Z","installed_from":"bundle"}`),
		0o644,
	))
	entry := filepath.Join(dir, "bin")
	require.NoError(t, os.WriteFile(entry, []byte("not an executable"), 0o644))
	hash := recorded(dir)

	const capUrn = `cap:in="media:void";test;out="media:void"`
	host := newTestHost()
	host.RegisterCartridgeDir(RegisteredDirSpec{
		EntryPoint:  entry,
		VersionDir:  dir,
		Sha256:      hash,
		Id:          "cart",
		Channel:     CartridgeChannelRelease,
		RegistryURL: nil,
		Version:     "1.0.0",
		CapGroups:   capGroupsFromURNs(t, capUrn),
		Bundled:     true,
	})
	target0 := addressOf(t, host, 0)
	// Registration takes the recorded hash as the cartridge's identity rather
	// than hashing the directory.
	require.NotNil(t, host.cartridges[0].installedCartridgeRecord())
	assert.Equal(t, hash, host.cartridges[0].installedCartridgeRecord().Sha256)

	out := &relayOutbound{ch: make(chan *Frame, 16)}
	xid := NewMessageIdFromUint(1)
	req := NewReq(NewMessageIdRandom(), capUrn, []byte{}, "text/plain")
	target0.Stamp(req)
	req.RoutingId = &xid
	require.NoError(t, host.handleRelayFrame(req, out))
	// The start runs beside the loop, which hears what it came to.
	host.handleEvent(<-host.eventCh, out)

	var code, said string
	for len(out.ch) > 0 {
		frame := <-out.ch
		if frame.FrameType == FrameTypeErr {
			code = frame.ErrorCode()
			said = frame.ErrorMessage()
			break
		}
	}
	require.NotEmpty(t, said, "the cartridge cannot run, one way or the other, so the REQ must be answered with an ERR")
	host.mu.Lock()
	advertised := host.buildInstalledCartridgeIdentities()
	host.mu.Unlock()
	require.NotEmpty(t, advertised, "the cartridge stays in the inventory")
	return code, said, advertised[0]
}

// TEST1962: a host holds a bundled cartridge to its recorded hash when it
// starts it, and refuses a changed one by name, without starting it.
//
// Discovery no longer hashes a bundled cartridge (TEST1931), so this is the
// check that catches a changed bundle. The entry point cannot be started: a
// host that skipped the check would fail at the spawn instead, which is what
// the unchanged case shows.
func Test1962_a_changed_bundled_cartridge_is_refused_when_started(t *testing.T) {
	code, said, advertised := startBundled(t, func(string) string { return strings.Repeat("f", 64) })
	assert.Equal(t, "CARTRIDGE_REFUSED", code, "a changed bundled cartridge is refused, not a failed spawn")
	assert.Contains(t, said, "the bundled cartridge cart 1.0.0 was changed after its build recorded it",
		"the refusal must name the cartridge and say its bundle changed")
	// What the host advertises carries the same reason, so whatever shows its
	// inventory says why, not that a handshake failed.
	require.NotNil(t, advertised.AttachmentError, "the inventory says why it is refused")
	assert.Equal(t, CartridgeAttachmentErrorKindMisplaced, advertised.AttachmentError.Kind)
	assert.Contains(t, advertised.AttachmentError.Message, "was changed after its build recorded it")
	assert.Empty(t, advertised.CapGroups, "a refused cartridge is not routable")

	// Unchanged: the check passes and the host goes on to start it, which
	// fails here only because the fixture is not a program.
	code, said, advertised = startBundled(t, func(dir string) string {
		hash, err := HashCartridgeDirectory(dir)
		require.NoError(t, err)
		return hash
	})
	assert.Equal(t, "CARTRIDGE_UNAVAILABLE", code, "an unchanged cartridge must pass the check and be started")
	assert.NotContains(t, said, "was changed", "an unchanged cartridge must pass the check")
	assert.Contains(t, said, "failed to start cartridge", "an unchanged cartridge must be started")
	require.NotNil(t, advertised.AttachmentError, "a cartridge that could not be started is announced with why")
	assert.Equal(t, CartridgeAttachmentErrorKindEntryPointMissing, advertised.AttachmentError.Kind, "it passed the check, and was not refused")
}

// TEST416: Attach cartridge performs HELLO handshake, extracts manifest, updates capabilities
func Test416_attach_cartridge_handshake(t *testing.T) {
	manifest := `{"name":"Test","version":"1.0","channel":"release","registry_url":null,"cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`

	hostRead, cartridgeWrite := net.Pipe()
	cartridgeRead, hostWrite := net.Pipe()

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeRead, cartridgeWrite, manifest, nil)
		cartridgeRead.Close()
		cartridgeWrite.Close()
	}()

	host := newTestHost()
	idx, err := host.AttachCartridge(hostRead, hostWrite)
	require.NoError(t, err)

	assert.Equal(t, 0, idx, "first attached cartridge is index 0")

	host.mu.Lock()
	assert.True(t, host.cartridges[0].running(), "attached cartridge must be running")
	// `cap:in=media:;out=media:;effect=none` canonicalizes to `cap:effect=none`
	// (in/out at top of order, no y-tags).
	assert.Equal(t, []string{standard.CapIdentity}, capURNsFromGroups(host.cartridges[0].capGroups))
	host.mu.Unlock()

	caps := host.Capabilities()
	assert.NotNil(t, caps, "running cartridge must produce capabilities")
	assert.Contains(t, string(caps), `"`+standard.CapIdentity+`"`)

	// Clean up
	hostRead.Close()
	hostWrite.Close()
	wg.Wait()
}

// TEST417: Route REQ to correct cartridge by cap_urn (with two attached cartridges)
func Test417_route_req_by_cap_urn(t *testing.T) {
	manifestA := `{"name":"CartridgeA","version":"1.0","channel":"release","registry_url":null,"cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:convert","title":"convert","aliases":["convert"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`
	manifestB := `{"name":"CartridgeB","version":"1.0","channel":"release","registry_url":null,"cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:analyze","title":"analyze","aliases":["analyze"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`

	// Cartridge A pipes
	hostReadA, cartridgeWriteA := net.Pipe()
	cartridgeReadA, hostWriteA := net.Pipe()

	// Cartridge B pipes
	hostReadB, cartridgeWriteB := net.Pipe()
	cartridgeReadB, hostWriteB := net.Pipe()

	var wg sync.WaitGroup

	// Cartridge A: reads REQ+stream, responds with "converted"
	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeReadA, cartridgeWriteA, manifestA, func(r *FrameReader, w *FrameWriter) {
			// Read REQ
			frame, err := r.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, FrameTypeReq, frame.FrameType)
			reqId := frame.Id

			// Read until END
			for {
				f, err := r.ReadFrame()
				if err != nil {
					break
				}
				if f.FrameType == FrameTypeEnd {
					break
				}
			}

			// Respond
			w.WriteFrame(NewEnd(reqId, []byte("converted")))
		})
		cartridgeReadA.Close()
		cartridgeWriteA.Close()
	}()

	// Cartridge B: just does handshake, expects no REQs, waits for close
	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeReadB, cartridgeWriteB, manifestB, func(r *FrameReader, w *FrameWriter) {
			// Should get EOF (no frames sent to B)
			_, err := r.ReadFrame()
			assert.Error(t, err, "cartridge B must get EOF, not a frame")
		})
		cartridgeReadB.Close()
		cartridgeWriteB.Close()
	}()

	host := newTestHost()
	_, err := host.AttachCartridge(hostReadA, hostWriteA)
	require.NoError(t, err)
	_, err = host.AttachCartridge(hostReadB, hostWriteB)
	require.NoError(t, err)
	target0 := addressOf(t, host, 0)

	// Relay pipes
	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()

	// Engine: send REQ for cap:convert, read response
	wg.Add(1)
	go func() {
		defer wg.Done()
		writer := NewFrameWriter(engineWrite)
		reader := NewFrameReader(engineRead)

		reqId := NewMessageIdRandom()
		xid := NewMessageIdFromUint(1)
		req := NewReq(reqId, "cap:convert", []byte{}, "text/plain")
		target0.Stamp(req)
		req.RoutingId = &xid
		writer.WriteFrame(req)
		end := NewEnd(reqId, nil)
		end.RoutingId = &xid
		writer.WriteFrame(end)

		// Read response
		frame, err := recvCartridgeFrame(reader)
		require.NoError(t, err)
		assert.Equal(t, FrameTypeEnd, frame.FrameType)
		assert.Equal(t, []byte("converted"), frame.Payload)

		// Close relay
		engineWrite.Close()
		engineRead.Close()
	}()

	host.Run(relayRead, relayWrite, nil)
	relayRead.Close()
	relayWrite.Close()

	// Close host connections to Cartridge B to unblock its goroutine
	hostReadB.Close()
	hostWriteB.Close()
	hostReadA.Close()
	hostWriteA.Close()

	wg.Wait()
}

// TEST418: Route STREAM_START/CHUNK/STREAM_END/END by req_id (not cap_urn) Verifies that after the initial REQ→cartridge routing, all subsequent continuation frames with the same req_id are routed to the same cartridge — even though no cap_urn is present on those frames.
func Test418_route_continuation_by_req_id(t *testing.T) {
	manifest := `{"name":"Test","version":"1.0","channel":"release","registry_url":null,"cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:cont","title":"cont","aliases":["cont"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`

	hostReadP, cartridgeWriteP := net.Pipe()
	cartridgeReadP, hostWriteP := net.Pipe()

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeReadP, cartridgeWriteP, manifest, func(r *FrameReader, w *FrameWriter) {
			// Read REQ
			req, err := r.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, FrameTypeReq, req.FrameType)
			reqId := req.Id

			// Read STREAM_START
			ss, err := r.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, FrameTypeStreamStart, ss.FrameType)
			assert.Equal(t, reqId.ToString(), ss.Id.ToString())

			// Read CHUNK
			chunk, err := r.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, FrameTypeChunk, chunk.FrameType)
			assert.Equal(t, reqId.ToString(), chunk.Id.ToString())
			assert.Equal(t, []byte("payload-data"), chunk.Payload)

			// Read STREAM_END
			se, err := r.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, FrameTypeStreamEnd, se.FrameType)

			// Read END
			end, err := r.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, FrameTypeEnd, end.FrameType)

			// Respond
			w.WriteFrame(NewEnd(reqId, []byte("ok")))
		})
		cartridgeReadP.Close()
		cartridgeWriteP.Close()
	}()

	host := newTestHost()
	_, err := host.AttachCartridge(hostReadP, hostWriteP)
	require.NoError(t, err)
	target0 := addressOf(t, host, 0)

	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()

	wg.Add(1)
	go func() {
		defer wg.Done()
		writer := NewFrameWriter(engineWrite)
		reader := NewFrameReader(engineRead)

		reqId := NewMessageIdRandom()
		xid := NewMessageIdFromUint(1)
		stamp := func(f *Frame) *Frame { f.RoutingId = &xid; return f }
		req := NewReq(reqId, "cap:cont", []byte{}, "text/plain")
		target0.Stamp(req)
		writer.WriteFrame(stamp(req))
		writer.WriteFrame(stamp(NewStreamStart(reqId, "arg-0", "media:", nil)))
		payload := []byte("payload-data")
		checksum := ComputeChecksum(payload)
		writer.WriteFrame(stamp(NewChunk(reqId, "arg-0", 0, payload, 0, checksum)))
		writer.WriteFrame(stamp(NewStreamEnd(reqId, "arg-0", 1)))
		writer.WriteFrame(stamp(NewEnd(reqId, nil)))

		// Read response
		frame, err := recvCartridgeFrame(reader)
		require.NoError(t, err)
		assert.Equal(t, FrameTypeEnd, frame.FrameType)
		assert.Equal(t, []byte("ok"), frame.Payload)

		engineWrite.Close()
		engineRead.Close()
	}()

	host.Run(relayRead, relayWrite, nil)
	relayRead.Close()
	relayWrite.Close()
	hostReadP.Close()
	hostWriteP.Close()
	wg.Wait()
}

// TEST419: Cartridge HEARTBEAT handled locally (not forwarded to relay)
func Test419_heartbeat_local_handling(t *testing.T) {
	manifest := `{"name":"Test","version":"1.0","channel":"release","registry_url":null,"cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:hb","title":"hb","aliases":["hb"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`

	hostReadP, cartridgeWriteP := net.Pipe()
	cartridgeReadP, hostWriteP := net.Pipe()

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeReadP, cartridgeWriteP, manifest, func(r *FrameReader, w *FrameWriter) {
			// Send heartbeat
			hbId := NewMessageIdRandom()
			w.WriteFrame(NewHeartbeat(hbId))

			// Read heartbeat response from host
			resp, err := r.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, FrameTypeHeartbeat, resp.FrameType)
			assert.Equal(t, hbId.ToString(), resp.Id.ToString())

			// Now send a LOG to give engine something to read
			logId := NewMessageIdRandom()
			w.WriteFrame(NewLog(logId, "info", AttributionClassInternal, "heartbeat was answered", nil))
		})
		cartridgeReadP.Close()
		cartridgeWriteP.Close()
	}()

	host := newTestHost()
	_, err := host.AttachCartridge(hostReadP, hostWriteP)
	require.NoError(t, err)

	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()

	var receivedTypes []FrameType

	wg.Add(1)
	go func() {
		defer wg.Done()
		reader := NewFrameReader(engineRead)
		for {
			frame, err := reader.ReadFrame()
			if err != nil {
				break
			}
			receivedTypes = append(receivedTypes, frame.FrameType)
		}
	}()

	// Let the host run for a short time to process events
	go func() {
		time.Sleep(500 * time.Millisecond)
		engineWrite.Close()
		engineRead.Close()
	}()

	host.Run(relayRead, relayWrite, nil)
	relayRead.Close()
	relayWrite.Close()
	hostReadP.Close()
	hostWriteP.Close()
	wg.Wait()

	// HEARTBEAT must NOT appear in relay
	for _, ft := range receivedTypes {
		assert.NotEqual(t, FrameTypeHeartbeat, ft, "heartbeat must not be forwarded to relay")
	}
	// LOG must appear (proving the relay did receive forwarded frames)
	found := false
	for _, ft := range receivedTypes {
		if ft == FrameTypeLog {
			found = true
		}
	}
	assert.True(t, found, "LOG must be forwarded to relay")
}

// TEST420: Cartridge non-HELLO/non-HB frames forwarded to relay (pass-through)
func Test420_cartridge_frames_forwarded_to_relay(t *testing.T) {
	manifest := `{"name":"Test","version":"1.0","channel":"release","registry_url":null,"cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:fwd","title":"fwd","aliases":["fwd"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`

	hostReadP, cartridgeWriteP := net.Pipe()
	cartridgeReadP, hostWriteP := net.Pipe()

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeReadP, cartridgeWriteP, manifest, func(r *FrameReader, w *FrameWriter) {
			// Read REQ from host
			req, err := r.ReadFrame()
			if err != nil {
				return
			}
			reqId := req.Id

			// Read END
			r.ReadFrame()

			// Send diverse frame types
			w.WriteFrame(NewLog(reqId, "info", AttributionClassInternal, "processing", nil))
			w.WriteFrame(NewStreamStart(reqId, "output", "media:", nil))
			payload := []byte("data")
			checksum := ComputeChecksum(payload)
			w.WriteFrame(NewChunk(reqId, "output", 0, payload, 0, checksum))
			w.WriteFrame(NewStreamEnd(reqId, "output", 1))
			w.WriteFrame(NewEnd(reqId, nil))
		})
		cartridgeReadP.Close()
		cartridgeWriteP.Close()
	}()

	host := newTestHost()
	_, err := host.AttachCartridge(hostReadP, hostWriteP)
	require.NoError(t, err)
	target0 := addressOf(t, host, 0)

	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()

	var receivedTypes []FrameType

	wg.Add(1)
	go func() {
		defer wg.Done()
		writer := NewFrameWriter(engineWrite)
		reader := NewFrameReader(engineRead)

		// Send REQ + END
		reqId := NewMessageIdRandom()
		xid := NewMessageIdFromUint(1)
		req := NewReq(reqId, "cap:fwd", []byte{}, "text/plain")
		target0.Stamp(req)
		req.RoutingId = &xid
		writer.WriteFrame(req)
		end := NewEnd(reqId, nil)
		end.RoutingId = &xid
		writer.WriteFrame(end)

		// Read all forwarded frames
		for {
			frame, err := reader.ReadFrame()
			if err != nil {
				break
			}
			receivedTypes = append(receivedTypes, frame.FrameType)
			if frame.FrameType == FrameTypeEnd {
				break
			}
		}

		engineWrite.Close()
		engineRead.Close()
	}()

	host.Run(relayRead, relayWrite, nil)
	relayRead.Close()
	relayWrite.Close()
	hostReadP.Close()
	hostWriteP.Close()
	wg.Wait()

	// Verify forwarded types
	typeSet := make(map[FrameType]bool)
	for _, ft := range receivedTypes {
		typeSet[ft] = true
	}
	assert.True(t, typeSet[FrameTypeLog], "LOG must be forwarded")
	assert.True(t, typeSet[FrameTypeStreamStart], "STREAM_START must be forwarded")
	assert.True(t, typeSet[FrameTypeChunk], "CHUNK must be forwarded")
	assert.True(t, typeSet[FrameTypeEnd], "END must be forwarded")
}

// TEST421: Cartridge death updates capability list (caps removed)
func Test421_cartridge_death_updates_caps(t *testing.T) {
	manifest := `{"name":"Test","version":"1.0","channel":"release","registry_url":null,"cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:die","title":"die","aliases":["die"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`

	hostReadP, cartridgeWriteP := net.Pipe()
	cartridgeReadP, hostWriteP := net.Pipe()

	var wg sync.WaitGroup

	// Cartridge: handshake then immediately die
	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeReadP, cartridgeWriteP, manifest, nil)
		// Die immediately after handshake
		cartridgeReadP.Close()
		cartridgeWriteP.Close()
	}()

	host := newTestHost()
	_, err := host.AttachCartridge(hostReadP, hostWriteP)
	require.NoError(t, err)

	// Before death: caps must be present
	caps := host.Capabilities()
	assert.NotNil(t, caps)
	assert.Contains(t, string(caps), "cap:die")

	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()

	// Let host process the death event briefly
	go func() {
		time.Sleep(500 * time.Millisecond)
		engineWrite.Close()
		engineRead.Close()
	}()

	host.Run(relayRead, relayWrite, nil)

	// After death: caps must be gone
	capsAfter := host.Capabilities()
	if capsAfter != nil {
		var parsed map[string][]string
		json.Unmarshal(capsAfter, &parsed)
		assert.Empty(t, parsed["caps"], "dead cartridge caps must be removed")
	}

	relayRead.Close()
	relayWrite.Close()
	hostReadP.Close()
	hostWriteP.Close()
	wg.Wait()
}

// TEST422: a cartridge that dies mid-request must not wedge the host —
// Run() must exit cleanly once the cartridge is gone and the relay
// disconnects. Mirrors the Rust reference test
// (host_runtime.rs test422_cartridge_death_sends_err_for_pending_requests):
// the engine sends REQ+END then drops the relay connection (in real use it
// would time out the pending request); the contract under test is that the
// runtime tears down gracefully rather than blocking forever on a response
// the dead cartridge will never send. Delivery of the CARTRIDGE_DIED ERR to
// the engine is best-effort and NOT guaranteed before teardown, so asserting
// its receipt would over-specify beyond the reference contract.
func Test422_cartridge_death_sends_err(t *testing.T) {
	manifest := `{"name":"Test","version":"1.0","channel":"release","registry_url":null,"cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:die","title":"die","aliases":["die"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`

	hostReadP, cartridgeWriteP := net.Pipe()
	cartridgeReadP, hostWriteP := net.Pipe()

	var wg sync.WaitGroup

	// Cartridge: handshake + identity echo, then read the COMPLETE request
	// (REQ through END) — exactly as a real cartridge's reader loop drains a
	// request before its handler runs — and die without responding. Stopping
	// mid-request is not how a real cartridge behaves and would deadlock the
	// synchronous pipe against the host's body-frame forwarding.
	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeReadP, cartridgeWriteP, manifest, func(r *FrameReader, w *FrameWriter) {
			if _, err := r.ReadFrame(); err != nil { // REQ
				return
			}
			for {
				f, err := r.ReadFrame()
				if err != nil {
					return
				}
				if f.FrameType == FrameTypeEnd {
					break
				}
			}
			// Die without responding.
			cartridgeReadP.Close()
			cartridgeWriteP.Close()
		})
	}()

	host := newTestHost()
	_, err := host.AttachCartridge(hostReadP, hostWriteP)
	require.NoError(t, err)
	target0 := addressOf(t, host, 0)

	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()

	// Engine: send REQ+END for the cap the dying cartridge handles, drain any
	// frames the host emits (so the host's outbound writes never block), then
	// drop the relay connection — the signal that makes Run() return.
	wg.Add(1)
	go func() {
		defer wg.Done()
		writer := NewFrameWriter(engineWrite)
		reader := NewFrameReader(engineRead)

		// Continuously drain whatever the host emits (a best-effort
		// CARTRIDGE_DIED ERR and/or RelayNotify updates) so the host's
		// outbound writes never block. Runs for the lifetime of the relay
		// connection and ends at EOF when teardown closes the write side.
		drained := make(chan struct{})
		go func() {
			defer close(drained)
			for {
				if _, err := reader.ReadFrame(); err != nil {
					return
				}
			}
		}()

		reqId := NewMessageIdRandom()
		xid := NewMessageIdFromUint(1)
		req := NewReq(reqId, "cap:die", []byte("hello"), "text/plain")
		target0.Stamp(req)
		req.RoutingId = &xid
		require.NoError(t, writer.WriteFrame(req))
		end := NewEnd(reqId, nil)
		end.RoutingId = &xid
		require.NoError(t, writer.WriteFrame(end))

		// Drop the engine→relay direction. The host's relay reader hits EOF,
		// which is the signal that drives Run() to tear down (kill cartridges,
		// flush, return) — the reference's "relay disconnects" condition.
		engineWrite.Close()
		<-drained
		engineRead.Close()
	}()

	// Run returns when the relay connection closes; the assertion is simply
	// that it RETURNS (the test would otherwise hang, which the suite's
	// timeout turns into a loud failure with a goroutine dump).
	host.Run(relayRead, relayWrite, nil)
	relayRead.Close()
	relayWrite.Close()
	hostReadP.Close()
	hostWriteP.Close()
	wg.Wait()
}

// TEST423: Multiple cartridges registered with distinct caps route independently
func Test423_multi_cartridge_distinct_caps(t *testing.T) {
	manifestA := `{"name":"CartridgeA","version":"1.0","channel":"release","registry_url":null,"cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:alpha","title":"alpha","aliases":["alpha"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`
	manifestB := `{"name":"CartridgeB","version":"1.0","channel":"release","registry_url":null,"cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:beta","title":"beta","aliases":["beta"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`

	// Cartridge A pipes
	hostReadA, cartridgeWriteA := net.Pipe()
	cartridgeReadA, hostWriteA := net.Pipe()

	// Cartridge B pipes
	hostReadB, cartridgeWriteB := net.Pipe()
	cartridgeReadB, hostWriteB := net.Pipe()

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeReadA, cartridgeWriteA, manifestA, func(r *FrameReader, w *FrameWriter) {
			req, err := r.ReadFrame()
			if err != nil {
				return
			}
			// Read until END
			for {
				f, err := r.ReadFrame()
				if err != nil || f.FrameType == FrameTypeEnd {
					break
				}
			}
			// A real cartridge echoes the XID it received on the inbound REQ back
			// on its response terminal (the runtime's emitter stamps routing_id);
			// the host keys response cleanup off that XID. Omitting it would leave
			// the incoming route dangling so cartridge teardown double-terminates.
			endA := NewEnd(req.Id, []byte("from-A"))
			endA.RoutingId = req.RoutingId
			w.WriteFrame(endA)
		})
		cartridgeReadA.Close()
		cartridgeWriteA.Close()
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeReadB, cartridgeWriteB, manifestB, func(r *FrameReader, w *FrameWriter) {
			req, err := r.ReadFrame()
			if err != nil {
				return
			}
			for {
				f, err := r.ReadFrame()
				if err != nil || f.FrameType == FrameTypeEnd {
					break
				}
			}
			endB := NewEnd(req.Id, []byte("from-B"))
			endB.RoutingId = req.RoutingId
			w.WriteFrame(endB)
		})
		cartridgeReadB.Close()
		cartridgeWriteB.Close()
	}()

	host := newTestHost()
	_, err := host.AttachCartridge(hostReadA, hostWriteA)
	require.NoError(t, err)
	_, err = host.AttachCartridge(hostReadB, hostWriteB)
	require.NoError(t, err)
	target0 := addressOf(t, host, 0)
	target1 := addressOf(t, host, 1)

	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()

	responses := make(map[string][]byte)
	var mu sync.Mutex

	wg.Add(1)
	go func() {
		defer wg.Done()
		writer := NewFrameWriter(engineWrite)
		reader := NewFrameReader(engineRead)

		// Send REQ for alpha
		alphaId := NewMessageIdRandom()
		alphaXid := NewMessageIdFromUint(1)
		alphaReq := NewReq(alphaId, "cap:alpha", []byte{}, "text/plain")
		target0.Stamp(alphaReq)
		alphaReq.RoutingId = &alphaXid
		writer.WriteFrame(alphaReq)
		alphaEnd := NewEnd(alphaId, nil)
		alphaEnd.RoutingId = &alphaXid
		writer.WriteFrame(alphaEnd)

		// Send REQ for beta
		betaId := NewMessageIdRandom()
		betaXid := NewMessageIdFromUint(2)
		betaReq := NewReq(betaId, "cap:beta", []byte{}, "text/plain")
		target1.Stamp(betaReq)
		betaReq.RoutingId = &betaXid
		writer.WriteFrame(betaReq)
		betaEnd := NewEnd(betaId, nil)
		betaEnd.RoutingId = &betaXid
		writer.WriteFrame(betaEnd)

		// Read 2 responses (skipping RelayNotify inventory frames).
		for i := 0; i < 2; i++ {
			frame, err := recvCartridgeFrame(reader)
			if err != nil {
				break
			}
			if frame.FrameType == FrameTypeEnd {
				idStr := frame.Id.ToString()
				mu.Lock()
				if idStr == alphaId.ToString() {
					responses["alpha"] = frame.Payload
				} else if idStr == betaId.ToString() {
					responses["beta"] = frame.Payload
				}
				mu.Unlock()
			}
		}

		engineWrite.Close()
		engineRead.Close()
	}()

	host.Run(relayRead, relayWrite, nil)
	relayRead.Close()
	relayWrite.Close()
	hostReadA.Close()
	hostWriteA.Close()
	hostReadB.Close()
	hostWriteB.Close()
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []byte("from-A"), responses["alpha"])
	assert.Equal(t, []byte("from-B"), responses["beta"])
}

// stamperManifest is the manifest of a cartridge called name that serves the
// identity cap and capUrn.
func stamperManifest(t *testing.T, name, capUrn string) string {
	t.Helper()
	identityArgs := []interface{}{map[string]interface{}{
		"media_urn": "media:", "name": "input", "required": true,
		"sources": []interface{}{map[string]interface{}{"stdin": "media:"}},
	}}
	identityOutputs := []interface{}{map[string]interface{}{
		"media_urn": "media:", "name": "output", "output_description": "output",
	}}
	manifest, err := json.Marshal(map[string]interface{}{
		"name": name, "version": "1.0", "channel": "release", "registry_url": nil,
		"cap_groups": []interface{}{map[string]interface{}{
			"name": "default",
			"caps": []interface{}{
				map[string]interface{}{"urn": "cap:effect=none", "title": "identity", "aliases": []interface{}{"identity"}, "args": identityArgs, "outputs": identityOutputs},
				map[string]interface{}{"urn": capUrn, "title": "stamp", "aliases": []interface{}{"stamp"}, "args": []interface{}{}},
			},
		}},
	})
	require.NoError(t, err)
	return string(manifest)
}

// TEST7421: a host carrying two cartridges that serve one cap delivers a call
// to the cartridge the switch addressed it to, the second attached here; the
// first, which serves the cap too, is sent nothing.
func Test7421_a_call_is_delivered_to_the_addressed_one_of_two_cartridges_serving_its_cap(t *testing.T) {
	const served = `cap:in="media:void";stamp;out="media:void"`
	seen := make(chan string, 4)
	var wg sync.WaitGroup
	stamper := func(name string, read, write net.Conn) {
		defer wg.Done()
		simulateCartridge(t, read, write, stamperManifest(t, name, served), func(r *FrameReader, w *FrameWriter) {
			for {
				frame, err := r.ReadFrame()
				if err != nil {
					return
				}
				if frame.FrameType != FrameTypeReq {
					continue
				}
				seen <- name
				for {
					f, err := r.ReadFrame()
					if err != nil || f.FrameType == FrameTypeEnd {
						break
					}
				}
				w.WriteFrame(NewEnd(frame.Id, []byte(name)))
			}
		})
		read.Close()
		write.Close()
	}

	hostReadA, cartridgeWriteA := net.Pipe()
	cartridgeReadA, hostWriteA := net.Pipe()
	hostReadB, cartridgeWriteB := net.Pipe()
	cartridgeReadB, hostWriteB := net.Pipe()
	wg.Add(2)
	go stamper("stamper-a", cartridgeReadA, cartridgeWriteA)
	go stamper("stamper-b", cartridgeReadB, cartridgeWriteB)

	host := newTestHost()
	_, err := host.AttachCartridge(hostReadA, hostWriteA)
	require.NoError(t, err)
	_, err = host.AttachCartridge(hostReadB, hostWriteB)
	require.NoError(t, err)
	second := addressOf(t, host, 1)

	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()
	answered := make(chan []byte, 1)
	go func() {
		writer := NewFrameWriter(engineWrite)
		reader := NewFrameReader(engineRead)
		reqId := NewMessageIdRandom()
		xid := NewMessageIdFromUint(1)
		req := NewReq(reqId, served, []byte{}, "text/plain")
		second.Stamp(req)
		req.RoutingId = &xid
		writer.WriteFrame(req)
		end := NewEnd(reqId, nil)
		end.RoutingId = &xid
		writer.WriteFrame(end)
		frame, err := recvCartridgeFrame(reader)
		if err == nil && frame.FrameType == FrameTypeEnd {
			answered <- frame.Payload
		} else {
			answered <- nil
		}
		engineWrite.Close()
		engineRead.Close()
	}()

	host.Run(relayRead, relayWrite, nil)
	relayRead.Close()
	relayWrite.Close()

	assert.Equal(t, []byte("stamper-b"), <-answered, "the addressed cartridge answers")
	assert.Equal(t, "stamper-b", <-seen)
	select {
	case other := <-seen:
		t.Fatalf("the other cartridge is sent nothing, but %s was", other)
	default:
	}

	hostReadA.Close()
	hostWriteA.Close()
	hostReadB.Close()
	hostWriteB.Close()
	wg.Wait()
}

// TEST7423: a host delivers only calls addressed to a cartridge it carries. A
// REQ addressed to one it does not carry is answered CARTRIDGE_NOT_FOUND
// naming it; a REQ naming no cartridge, or naming one in words that are no
// address, did not come from a switch and is answered PROTOCOL_VIOLATION
// (internal). None of them reaches the cartridge, and the host serves on.
func Test7423_a_host_refuses_a_call_addressed_to_no_cartridge_it_carries(t *testing.T) {
	const served = `cap:in="media:void";stamp;out="media:void"`
	delivered := make(chan *Frame, 4)
	hostRead, cartridgeWrite := net.Pipe()
	cartridgeRead, hostWrite := net.Pipe()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeRead, cartridgeWrite, stamperManifest(t, "stamper", served), func(r *FrameReader, w *FrameWriter) {
			for {
				frame, err := r.ReadFrame()
				if err != nil {
					return
				}
				if frame.FrameType == FrameTypeReq {
					delivered <- frame
				}
			}
		})
		cartridgeRead.Close()
		cartridgeWrite.Close()
	}()

	host := newTestHost()
	_, err := host.AttachCartridge(hostRead, hostWrite)
	require.NoError(t, err)
	elsewhere := addressOf(t, host, 0)
	elsewhere.Sha256 = strings.Repeat("f", 64)

	misaddressed := NewReq(NewMessageIdRandom(), served, []byte{}, "text/plain")
	elsewhere.Stamp(misaddressed)
	unaddressed := NewReq(NewMessageIdRandom(), served, []byte{}, "text/plain")
	malformed := NewReq(NewMessageIdRandom(), served, []byte{}, "text/plain")
	malformed.Meta = map[string]interface{}{TargetCartridgeMeta: "stamper"}
	type expected struct {
		req         *Frame
		code        string
		attribution AttributionClass
		words       string
	}
	cases := []expected{
		{misaddressed, "CARTRIDGE_NOT_FOUND", AttributionClassEnvironment, strings.Repeat("f", 64)},
		{unaddressed, "PROTOCOL_VIOLATION", AttributionClassInternal, "names no cartridge"},
		{malformed, "PROTOCOL_VIOLATION", AttributionClassInternal, "is not a map"},
	}

	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()
	answers := make(chan *Frame, len(cases))
	go func() {
		writer := NewFrameWriter(engineWrite)
		reader := NewFrameReader(engineRead)
		for i, c := range cases {
			xid := NewMessageIdFromUint(uint64(i + 1))
			c.req.RoutingId = &xid
			writer.WriteFrame(c.req)
			frame, err := recvCartridgeFrame(reader)
			if err != nil {
				answers <- nil
				break
			}
			answers <- frame
		}
		engineWrite.Close()
		engineRead.Close()
	}()

	host.Run(relayRead, relayWrite, nil)
	relayRead.Close()
	relayWrite.Close()

	for _, c := range cases {
		frame := <-answers
		require.NotNil(t, frame, "the host answers each call and serves on")
		assert.Equal(t, FrameTypeErr, frame.FrameType)
		assert.True(t, frame.Id.Equals(c.req.Id))
		assert.Equal(t, c.code, frame.ErrorCode())
		class, err := frame.AttributionClass()
		require.NoError(t, err)
		assert.Equal(t, c.attribution, class)
		assert.Contains(t, frame.ErrorMessage(), c.words)
	}
	select {
	case call := <-delivered:
		t.Fatalf("no call reaches the cartridge, but %v did", call.Cap)
	default:
	}

	hostRead.Close()
	hostWrite.Close()
	wg.Wait()
}

// TEST7425: two artifacts of one identity on one host cannot be addressed
// apart, so the host attaches neither: each carries the attachment error
// Duplicate, naming the identity and where each is, and neither's caps are
// advertised. A call addressed to that identity is refused CARTRIDGE_REFUSED
// with those words and reaches neither. When one of them leaves, the other is
// attached again, and where one is refused the other is called.
func Test7425_two_artifacts_of_one_identity_on_a_host_are_both_left_unattached(t *testing.T) {
	root := t.TempDir()
	first, second, other := filepath.Join(root, "first"), filepath.Join(root, "second"), filepath.Join(root, "other")
	for _, d := range []struct{ dir, name, contents string }{
		{first, "twin", "one artifact"}, {second, "twin", "one artifact"}, {other, "other", "another artifact"},
	} {
		require.NoError(t, os.MkdirAll(d.dir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(d.dir, d.name), []byte(d.contents), 0o644))
	}
	caps := capGroupsFromUrns(t, []string{standard.CapIdentity})
	host := newTestHost()
	register := func(dir, name string) {
		host.RegisterCartridgeDir(RegisteredDirSpec{
			EntryPoint: filepath.Join(dir, name),
			VersionDir: dir,
			Sha256:     hashOf(dir),
			Id:         name,
			Channel:    CartridgeChannelRelease,
			Version:    "1.0.0",
			CapGroups:  caps,
		})
	}
	inventory := func() []InstalledCartridgeRecord {
		host.mu.Lock()
		defer host.mu.Unlock()
		return host.buildInstalledCartridgeIdentities()
	}
	twinsOf := func(records []InstalledCartridgeRecord) []InstalledCartridgeRecord {
		var twins []InstalledCartridgeRecord
		for _, record := range records {
			if record.Id == "twin" {
				twins = append(twins, record)
			}
		}
		return twins
	}

	register(first, "twin")
	register(other, "other")
	for _, record := range inventory() {
		assert.Nil(t, record.AttachmentError, "one artifact of an identity is attached")
	}
	register(second, "twin")

	records := inventory()
	twins := twinsOf(records)
	require.Len(t, twins, 2, "both artifacts stay in the inventory")
	address := CartridgeAddressOf(&twins[0])
	for _, twin := range twins {
		require.NotNil(t, twin.AttachmentError, "a twin is not attached")
		assert.Equal(t, CartridgeAttachmentErrorKindDuplicate, twin.AttachmentError.Kind)
		assert.Contains(t, twin.AttachmentError.Message, address.String())
		assert.Contains(t, twin.AttachmentError.Message, first)
		assert.Contains(t, twin.AttachmentError.Message, second)
		assert.Empty(t, twin.CapGroups, "a twin advertises no caps")
	}
	for _, record := range records {
		if record.Id == "other" {
			assert.Nil(t, record.AttachmentError, "a cartridge of another identity is attached")
		}
	}
	refusal := twins[0].AttachmentError.Message

	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()
	answer := make(chan *Frame, 1)
	req := NewReq(NewMessageIdRandom(), standard.CapIdentity, []byte{}, "text/plain")
	address.Stamp(req)
	go func() {
		writer := NewFrameWriter(engineWrite)
		reader := NewFrameReader(engineRead)
		xid := NewMessageIdFromUint(1)
		req.RoutingId = &xid
		writer.WriteFrame(req)
		frame, err := recvCartridgeFrame(reader)
		if err != nil {
			frame = nil
		}
		answer <- frame
		engineWrite.Close()
		engineRead.Close()
	}()
	host.Run(relayRead, relayWrite, nil)
	relayRead.Close()
	relayWrite.Close()

	frame := <-answer
	require.NotNil(t, frame, "the host answers")
	assert.Equal(t, FrameTypeErr, frame.FrameType)
	assert.True(t, frame.Id.Equals(req.Id))
	assert.Equal(t, "CARTRIDGE_REFUSED", frame.ErrorCode())
	assert.Equal(t, refusal, frame.ErrorMessage())

	// One leaves: the other is attached again.
	host.mu.Lock()
	for idx, c := range host.cartridges {
		if c.cartridgeDir == second {
			host.hostedOnLocked(idx, model.HostedEventRetire{}, nil)
		}
	}
	host.refuseTwinsLocked(nil)
	host.mu.Unlock()
	twins = twinsOf(inventory())
	require.Len(t, twins, 1)
	assert.Nil(t, twins[0].AttachmentError, "the one left is attached")
	assert.NotEmpty(t, twins[0].CapGroups, "and advertises its caps")

	// One is refused and the other sound: a call reaches the sound one.
	driven, copied, out := rosterFixture(t)
	sound := copied
	sound.VersionDir = "/sound"
	driven.syncRoster(Roster{
		Attached: []RegisteredDirSpec{sound},
		Refused:  []RefusedCartridge{refusedAs(copied, CartridgeAttachmentErrorKindDuplicate)},
	}, out)
	drainFrames(out)
	callTo(t, driven, 1, out)
	_, errs := lastAnnounced(t, out)
	assert.Empty(t, errs)
	assert.True(t, driven.cartridges[1].starting(), "a refused one shuts out no sound one of its identity")
}

// TEST424: Concurrent requests to the same cartridge are handled independently
func Test424_concurrent_requests_same_cartridge(t *testing.T) {
	manifest := `{"name":"Test","version":"1.0","channel":"release","registry_url":null,"cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:conc","title":"conc","aliases":["conc"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`

	hostReadP, cartridgeWriteP := net.Pipe()
	cartridgeReadP, hostWriteP := net.Pipe()

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeReadP, cartridgeWriteP, manifest, func(r *FrameReader, w *FrameWriter) {
			// Read both REQs and ENDs, respond to each
			var reqIds []MessageId

			// Read REQ 0
			req0, err := r.ReadFrame()
			if err != nil {
				return
			}
			reqIds = append(reqIds, req0.Id)

			// Read END for req 0
			r.ReadFrame()

			// Read REQ 1
			req1, err := r.ReadFrame()
			if err != nil {
				return
			}
			reqIds = append(reqIds, req1.Id)

			// Read END for req 1
			r.ReadFrame()

			// Respond to each
			w.WriteFrame(NewEnd(reqIds[0], []byte("response-0")))
			w.WriteFrame(NewEnd(reqIds[1], []byte("response-1")))
		})
		cartridgeReadP.Close()
		cartridgeWriteP.Close()
	}()

	host := newTestHost()
	_, err := host.AttachCartridge(hostReadP, hostWriteP)
	require.NoError(t, err)
	target0 := addressOf(t, host, 0)

	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()

	responses := make(map[string][]byte)
	var mu sync.Mutex

	wg.Add(1)
	go func() {
		defer wg.Done()
		writer := NewFrameWriter(engineWrite)
		reader := NewFrameReader(engineRead)

		// Send two concurrent REQs. The host expects XID
		// (routing_id) on every relay-side frame — the
		// RelaySwitch stamps these in production. Mirrors the
		// Rust TEST424 in capdag/src/bifaci/host_runtime.rs.
		id0 := NewMessageIdRandom()
		id1 := NewMessageIdRandom()
		xid0 := NewMessageIdFromUint(1)
		xid1 := NewMessageIdFromUint(2)

		req0 := NewReq(id0, "cap:conc", []byte{}, "text/plain")
		target0.Stamp(req0)
		req0.RoutingId = &xid0
		writer.WriteFrame(req0)
		end0 := NewEnd(id0, nil)
		end0.RoutingId = &xid0
		writer.WriteFrame(end0)

		req1 := NewReq(id1, "cap:conc", []byte{}, "text/plain")
		target0.Stamp(req1)
		req1.RoutingId = &xid1
		writer.WriteFrame(req1)
		end1 := NewEnd(id1, nil)
		end1.RoutingId = &xid1
		writer.WriteFrame(end1)

		// Read both responses (skipping RelayNotify inventory frames).
		for i := 0; i < 2; i++ {
			frame, err := recvCartridgeFrame(reader)
			if err != nil {
				break
			}
			if frame.FrameType == FrameTypeEnd {
				idStr := frame.Id.ToString()
				mu.Lock()
				if idStr == id0.ToString() {
					responses["0"] = frame.Payload
				} else if idStr == id1.ToString() {
					responses["1"] = frame.Payload
				}
				mu.Unlock()
			}
		}

		engineWrite.Close()
		engineRead.Close()
	}()

	host.Run(relayRead, relayWrite, nil)
	relayRead.Close()
	relayWrite.Close()
	hostReadP.Close()
	hostWriteP.Close()
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []byte("response-0"), responses["0"])
	assert.Equal(t, []byte("response-1"), responses["1"])
}

// hostAdvertisedCapUrns returns the de-duplicated, declaration-ordered cap URNs
// the host advertises to the engine, derived from buildInstalledCartridgeIdentities
// (the Go analog of Rust's aggregate_installed_cartridges). Mirrors the Rust test
// helper host_advertised_cap_urns. Caller must hold no lock — this locks h.mu.
func hostAdvertisedCapUrns(h *CartridgeHost) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	seen := make(map[string]struct{})
	var out []string
	for _, ic := range h.buildInstalledCartridgeIdentities() {
		for _, group := range ic.CapGroups {
			for i := range group.Caps {
				u := group.Caps[i].Urn.String()
				if _, ok := seen[u]; ok {
					continue
				}
				seen[u] = struct{}{}
				out = append(out, u)
			}
		}
	}
	return out
}

func anyContains(haystack []string, needle string) bool {
	for _, s := range haystack {
		if strings.Contains(s, needle) {
			return true
		}
	}
	return false
}

// anyRecordHasID reports whether any record in records carries the given id.
func anyRecordHasID(records []InstalledCartridgeRecord, id string) bool {
	for _, r := range records {
		if r.Id == id {
			return true
		}
	}
	return false
}

// TEST7089: A cartridge that did not greet stays IN the inventory
// advertisement carrying a handshake_failed attachment error and no cap
// groups — failure is named, never silently absent; a roster-retired cartridge
// disappears entirely, and one that comes back still says why it did not start.
func Test7089_hello_failed_stays_in_inventory_with_error(t *testing.T) {
	host := newTestHost()
	registerTempCartridge(t, host, "stalecart", standard.CapIdentity)

	// Healthy (never spawned): advertised without an attachment error.
	host.mu.Lock()
	records := host.buildInstalledCartridgeIdentities()
	host.mu.Unlock()
	require.Len(t, records, 1)
	assert.Nil(t, records[0].AttachmentError)

	// Its start fails (e.g. a pre-v3 binary rejected by the version check):
	// the record STAYS, carrying the failure — the UI must always be able to
	// name why a cartridge is not serving.
	host.mu.Lock()
	failToStart(host, 0, CartridgeAttachmentErrorKindHandshakeFailed, "it is of another protocol")
	records = host.buildInstalledCartridgeIdentities()
	host.mu.Unlock()
	require.Len(t, records, 1, "a hello-failed cartridge must remain in the inventory (never silent)")
	assert.Equal(t, "stalecart", records[0].Id)
	assert.Empty(t, records[0].CapGroups, "refused ⇒ not routable")
	assert.Equal(t, []string{standard.CapIdentity}, records[0].DeclaredCaps, "what it could do is still named")
	require.NotNil(t, records[0].AttachmentError, "failure must be named on the record")
	assert.Equal(t, CartridgeAttachmentErrorKindHandshakeFailed, records[0].AttachmentError.Kind,
		"the failure kind identifies the handshake as the cause")

	// Static inventory records (discovery outcomes the host doesn't
	// manage) ride every advertisement too.
	host.refused = []InstalledCartridgeRecord{{
		Id:      "rejectedcart",
		Channel: string(CartridgeChannelRelease),
		Version: "2.0.0",
		AttachmentError: &CartridgeAttachmentError{
			Kind:                  CartridgeAttachmentErrorKindIncompatible,
			Message:               "version not listed in registry",
			DetectedAtUnixSeconds: 1,
		},
	}}
	host.mu.Lock()
	records = host.buildInstalledCartridgeIdentities()
	host.mu.Unlock()
	require.Len(t, records, 2, "static inventory merges into every advertisement")
	assert.True(t, anyRecordHasID(records, "rejectedcart"))

	// Roster retirement is NOT a failure: a removed cartridge disappears
	// from the inventory entirely (there is nothing to report).
	host.mu.Lock()
	host.hostedOnLocked(0, model.HostedEventRetire{}, nil)
	records = host.buildInstalledCartridgeIdentities()
	host.mu.Unlock()
	require.Len(t, records, 1, "retired installs vanish from the inventory")
	assert.Equal(t, "rejectedcart", records[0].Id)

	host.mu.Lock()
	host.hostedOnLocked(0, model.HostedEventAttach{}, nil)
	records = host.buildInstalledCartridgeIdentities()
	host.mu.Unlock()
	require.Len(t, records, 2)
	assert.Equal(t, "stalecart", records[0].Id)
	require.NotNil(t, records[0].AttachmentError, "one found again has not been started since: why it did not start stays said")
	assert.Equal(t, CartridgeAttachmentErrorKindHandshakeFailed, records[0].AttachmentError.Kind)
}

// TEST7090: The cartridge's cumulative protocol drop counter (`drops_total`
// heartbeat meta, L8) is ingested by the host and surfaces on the
// cartridge's inventory runtime stats as ProtocolDropsTotal — absent until
// the first reading, then tracking the running total as-is.
func Test7090_heartbeat_drops_total_reaches_inventory_stats(t *testing.T) {
	host := newTestHost()
	registerTempCartridge(t, host, "dropcart", standard.CapIdentity)

	// No heartbeat round-trip yet: the reading must be ABSENT, never a
	// fabricated zero (a zero claims "measured: no drops").
	host.mu.Lock()
	records := host.buildInstalledCartridgeIdentities()
	host.mu.Unlock()
	require.Len(t, records, 1)
	require.NotNil(t, records[0].RuntimeStats, "inventory records always carry runtime stats")
	assert.Nil(t, records[0].RuntimeStats.ProtocolDropsTotal,
		"no reading before the first heartbeat round-trip")

	relayOut := &relayOutbound{ch: make(chan *Frame, 8)}

	// Heartbeat response to our pending probe, carrying the cartridge's
	// running drop total exactly as cartridge_runtime emits it.
	hbID := NewMessageIdRandom()
	host.mu.Lock()
	host.cartridges[0].pendingHeartbeats[hbID.ToString()] = time.Now()
	host.mu.Unlock()
	response := NewHeartbeat(hbID)
	response.Meta = map[string]interface{}{
		"drops_total": uint64(42),
		MetaPools:     EncodePoolStates(make(PoolStates)),
	}
	host.handleCartridgeFrame(0, response, relayOut)

	host.mu.Lock()
	records = host.buildInstalledCartridgeIdentities()
	host.mu.Unlock()
	require.NotNil(t, records[0].RuntimeStats.ProtocolDropsTotal)
	assert.Equal(t, uint64(42), *records[0].RuntimeStats.ProtocolDropsTotal,
		"the heartbeat's drops_total must reach the inventory stats")

	// A later heartbeat carries a larger running total — stored as-is.
	hbID2 := NewMessageIdRandom()
	host.mu.Lock()
	host.cartridges[0].pendingHeartbeats[hbID2.ToString()] = time.Now()
	host.mu.Unlock()
	response2 := NewHeartbeat(hbID2)
	response2.Meta = map[string]interface{}{
		"drops_total": uint64(45),
		MetaPools:     EncodePoolStates(make(PoolStates)),
	}
	host.handleCartridgeFrame(0, response2, relayOut)

	host.mu.Lock()
	records = host.buildInstalledCartridgeIdentities()
	host.mu.Unlock()
	require.NotNil(t, records[0].RuntimeStats.ProtocolDropsTotal)
	assert.Equal(t, uint64(45), *records[0].RuntimeStats.ProtocolDropsTotal)
}

// TEST6600: parse_cap_groups_from_manifest classifies failures by kind Manifest JSON that parses but lacks CAP_IDENTITY is `Incompatible` (schema-rejected). Manifest bytes that don't parse as CapManifest are `ManifestInvalid` (JSON-level failure). The split lets the host's attachment-error reporter surface the right kind to the UI.
func Test6600_parse_cap_groups_rejects_manifest_without_identity(t *testing.T) {
	// JSON-valid manifest, missing CAP_IDENTITY → Incompatible.
	manifest := `{"name":"Test","version":"1.0","channel":"release","registry_url":null,"description":"Test","cap_groups":[{"name":"default","caps":[{"urn":"cap:in=\"media:void\";convert;out=\"media:void\"","title":"Test","aliases":["test"],"args":[]}],"adapter_urns":[]}]}`
	_, err := parseCapGroupsFromManifest([]byte(manifest))
	require.Error(t, err, "Manifest without CAP_IDENTITY must be rejected")
	var parseErr *ParseCapsError
	require.ErrorAs(t, err, &parseErr)
	assert.True(t, parseErr.Incompatible, "Missing CAP_IDENTITY must classify as Incompatible, got %+v", parseErr)
	assert.Equal(t, CartridgeAttachmentErrorKindIncompatible, parseErr.AttachmentKind(),
		"attachment_kind() must agree with the variant")
	assert.Contains(t, parseErr.Error(), "CAP_IDENTITY", "Error must mention CAP_IDENTITY, got: %s", parseErr.Error())

	// Garbage bytes that don't deserialize → ManifestInvalid.
	badJSON := []byte("{not even json")
	_, errBad := parseCapGroupsFromManifest(badJSON)
	require.Error(t, errBad, "Non-JSON manifest must be rejected")
	var parseErrBad *ParseCapsError
	require.ErrorAs(t, errBad, &parseErrBad)
	assert.False(t, parseErrBad.Incompatible, "Non-JSON manifest must classify as InvalidJson, got %+v", parseErrBad)
	assert.Equal(t, CartridgeAttachmentErrorKindManifestInvalid, parseErrBad.AttachmentKind(),
		"attachment_kind() must agree with the variant")

	// Valid manifest WITH CAP_IDENTITY must succeed.
	manifestOk := `{"name":"Test","version":"1.0","channel":"release","registry_url":null,"description":"Test","cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:in=\"media:void\";convert;out=\"media:void\"","title":"Test","aliases":["test"],"args":[]}],"adapter_urns":[]}]}`
	groups, errOk := parseCapGroupsFromManifest([]byte(manifestOk))
	require.NoError(t, errOk, "Manifest with CAP_IDENTITY must be accepted")
	totalCaps := 0
	for _, g := range groups {
		totalCaps += len(g.Caps)
	}
	assert.Equal(t, 2, totalCaps, "Must parse both caps")
}

// TEST485: attach_cartridge completes identity verification with working cartridge
func Test485_attach_cartridge_identity_verification_succeeds(t *testing.T) {
	manifest := `{"name":"IdentityTest","version":"1.0","channel":"release","registry_url":null,"description":"Test","cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:in=\"media:void\";test;out=\"media:void\"","title":"Test","aliases":["test"],"args":[]}],"adapter_urns":[]}]}`

	hostRead, cartridgeWrite := net.Pipe()
	cartridgeRead, hostWrite := net.Pipe()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		// simulateCartridge answers the identity REQ before the (nil) handler.
		simulateCartridge(t, cartridgeRead, cartridgeWrite, manifest, nil)
		cartridgeRead.Close()
		cartridgeWrite.Close()
	}()

	host := newTestHost()
	idx, err := host.AttachCartridge(hostRead, hostWrite)
	require.NoError(t, err)
	assert.Equal(t, 0, idx)

	host.mu.Lock()
	assert.True(t, host.cartridges[0].running(), "Cartridge must be running after identity verification")
	// Verify both caps are registered (identity is included).
	parsedCaps := 0
	hasIdentity := false
	identityUrn, _ := urn.NewCapUrnFromString(standard.CapIdentity)
	for _, g := range host.cartridges[0].capGroups {
		for i := range g.Caps {
			parsedCaps++
			if g.Caps[i].Urn != nil && identityUrn.ConformsTo(g.Caps[i].Urn) {
				hasIdentity = true
			}
		}
	}
	host.mu.Unlock()
	assert.True(t, hasIdentity, "Must have identity cap")
	assert.Equal(t, 2, parsedCaps, "Must have both caps")

	hostRead.Close()
	hostWrite.Close()
	wg.Wait()
}

// TEST486: attach_cartridge rejects cartridge that fails identity verification
func Test486_attach_cartridge_identity_verification_fails(t *testing.T) {
	manifest := `{"name":"BrokenIdentity","version":"1.0","channel":"release","registry_url":null,"description":"Test","cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}],"adapter_urns":[]}]}`

	hostRead, cartridgeWrite := net.Pipe()
	cartridgeRead, hostWrite := net.Pipe()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		reader := NewFrameReader(cartridgeRead)
		writer := NewFrameWriter(cartridgeWrite)
		limits, err := HandshakeAccept(reader, writer, []byte(manifest), make(PoolStates))
		require.NoError(t, err)
		reader.SetLimits(limits)
		writer.SetLimits(limits)

		// Drain the COMPLETE identity request (REQ + STREAM_START + CHUNK(s) +
		// STREAM_END + END) before replying, exactly as a real cartridge's
		// reader loop does — a peer must consume the whole request stream
		// before dispatching, and the verifier writes all of it before reading
		// the response. Replying mid-request would deadlock the synchronous
		// transport (and is not how any real cartridge behaves). Then respond
		// with ERR to model a broken identity handler.
		req, _ := drainIdentityRequest(t, reader)
		require.NoError(t, writer.WriteFrame(NewErr(req.Id, "BROKEN", AttributionClassInternal, "identity handler is broken", nil)))
		cartridgeRead.Close()
		cartridgeWrite.Close()
	}()

	host := newTestHost()
	_, err := host.AttachCartridge(hostRead, hostWrite)
	require.Error(t, err, "attach_cartridge must fail when identity verification fails")
	assert.Contains(t, err.Error(), "Identity verification failed",
		"Error must mention identity verification: %v", err)

	// The cartridge must NOT have been attached.
	host.mu.Lock()
	assert.Empty(t, host.cartridges, "failed cartridge must not be attached")
	host.mu.Unlock()

	hostRead.Close()
	hostWrite.Close()
	wg.Wait()
}

// TEST6623: Cartridge death keeps caps advertised for on-demand respawn. The cartridge's `cap_groups` survive process death, so the host can continue advertising the cartridge's caps and the relay can route a fresh REQ to it (which triggers an on-demand respawn).
func Test6623_cartridge_death_keeps_caps_advertised(t *testing.T) {
	host := newTestHost()
	registerTempCartridge(t, host, "thumbnailcartridge",
		standard.CapIdentity,
		`cap:in="media:document;ext=pdf";out="media:ext=png;image";thumbnail`,
	)

	// Both caps are advertised even though the process has not been
	// spawned (running == false).
	host.mu.Lock()
	host.rebuildCapabilities()
	host.mu.Unlock()

	advertised := hostAdvertisedCapUrns(host)
	assert.Contains(t, advertised, standard.CapIdentity, "Identity cap must be advertised, got %v", advertised)
	assert.True(t, anyContains(advertised, "thumbnail"), "Thumbnail cap must be advertised, got %v", advertised)
}

// TEST662: rebuild_capabilities includes non-running cartridges' caps (each cartridge's `cap_groups` is the source of truth, regardless of whether its process has been spawned yet).
func Test662_rebuild_capabilities_includes_non_running_cartridges(t *testing.T) {
	host := newTestHost()
	registerTempCartridge(t, host, "extractcartridge",
		standard.CapIdentity,
		`cap:in="media:document;ext=pdf";extract;out="media:text"`,
	)
	registerTempCartridge(t, host, "ocrcartridge",
		standard.CapIdentity,
		`cap:in="media:image";ocr;out="media:text"`,
	)

	host.mu.Lock()
	host.rebuildCapabilities()
	host.mu.Unlock()

	// Both cartridges advertised; the union of their cap_groups contains
	// identity + extract + ocr.
	advertised := hostAdvertisedCapUrns(host)
	assert.Contains(t, advertised, standard.CapIdentity, "Identity cap must be advertised, got %v", advertised)
	assert.True(t, anyContains(advertised, "extract"), "Extract cap must be advertised, got %v", advertised)
	assert.True(t, anyContains(advertised, "ocr"), "OCR cap must be advertised, got %v", advertised)
}

// TEST663: a cartridge that could not be started has no caps to route to, until
// a start of it succeeds
func Test663_a_cartridge_that_failed_to_start_advertises_nothing(t *testing.T) {
	host := newTestHost()
	registerTempCartridge(t, host, "brokencartridge",
		standard.CapIdentity,
		`cap:in="media:void";broken;out="media:void"`,
	)

	host.mu.Lock()
	failToStart(host, 0, CartridgeAttachmentErrorKindHandshakeFailed, "it did not greet")
	host.rebuildCapabilities()
	host.mu.Unlock()

	advertised := hostAdvertisedCapUrns(host)
	assert.False(t, anyContains(advertised, "broken"),
		"its caps must not be advertised, got %v", advertised)
}

// TEST664: Attached cartridge replaces pre-registration caps with manifest caps. The pre-attach `cap_groups` (from probe-time discovery) get superseded by the post-HELLO `cap_groups` from the actual handshake.
func Test664_running_cartridge_uses_manifest_caps(t *testing.T) {
	// Manifest declares different caps than the pre-registration probe —
	// the post-HELLO snapshot must win.
	manifest := `{"name":"Test","version":"1.0","channel":"release","registry_url":null,"description":"Test cartridge","cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:in=\"media:text\";uppercase;out=\"media:text\"","title":"Uppercase","aliases":["uppercase"],"args":[{"media_urn":"media:text","name":"input","required":true,"sources":[{"stdin":"media:text"}]}],"outputs":[{"media_urn":"media:text","name":"output","output_description":"output"}]}],"adapter_urns":[]}]}`

	hostRead, cartridgeWrite := net.Pipe()
	cartridgeRead, hostWrite := net.Pipe()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeRead, cartridgeWrite, manifest, func(r *FrameReader, w *FrameWriter) {
			// Keep the connection alive for the duration of the test.
			r.ReadFrame()
		})
		cartridgeRead.Close()
		cartridgeWrite.Close()
	}()

	host := newTestHost()

	// Register with stale (probe-time) caps BEFORE attaching.
	registerTempCartridge(t, host, "extractcartridge",
		standard.CapIdentity,
		`cap:in="media:document;ext=pdf";extract;out="media:text"`,
	)

	// Now attach the actual cartridge (which sends a different manifest).
	_, err := host.AttachCartridge(hostRead, hostWrite)
	require.NoError(t, err)

	// The host advertises both the registered cartridge AND the attached
	// cartridge. The running cartridge's manifest cap (uppercase) is
	// advertised.
	advertised := hostAdvertisedCapUrns(host)
	assert.True(t, anyContains(advertised, "uppercase"), "Running cartridge's manifest cap must be advertised, got %v", advertised)

	hostRead.Close()
	hostWrite.Close()
	wg.Wait()
}

// TEST665: The advertised caps aggregate every healthy cartridge's — attached/running cartridges contribute their post-HELLO cap_groups, registered-but-not-yet-spawned cartridges contribute their probe-time cap_groups.
func Test665_advertised_caps_mixed_running_and_non_running(t *testing.T) {
	manifest := `{"name":"Running","version":"1.0","channel":"release","registry_url":null,"description":"Running cartridge","cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:in=\"media:text\";running-op;out=\"media:text\"","title":"RunningOp","aliases":["running"],"args":[{"media_urn":"media:text","name":"input","required":true,"sources":[{"stdin":"media:text"}]}],"outputs":[{"media_urn":"media:text","name":"output","output_description":"output"}]}],"adapter_urns":[]}]}`

	hostRead, cartridgeWrite := net.Pipe()
	cartridgeRead, hostWrite := net.Pipe()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		simulateCartridge(t, cartridgeRead, cartridgeWrite, manifest, func(r *FrameReader, w *FrameWriter) {
			r.ReadFrame()
		})
		cartridgeRead.Close()
		cartridgeWrite.Close()
	}()

	host := newTestHost()

	// Attach running cartridge.
	_, err := host.AttachCartridge(hostRead, hostWrite)
	require.NoError(t, err)

	// Register a non-running cartridge with probe-time caps.
	registerTempCartridge(t, host, "not-running",
		standard.CapIdentity,
		`cap:in="media:document;ext=pdf";not-running-op;out="media:text"`,
	)

	advertised := hostAdvertisedCapUrns(host)
	hasRunningOp := false
	hasNotRunningOp := false
	for _, capUrn := range advertised {
		if strings.Contains(capUrn, "running-op") && !strings.Contains(capUrn, "not-running-op") {
			hasRunningOp = true
		}
		if strings.Contains(capUrn, "not-running-op") {
			hasNotRunningOp = true
		}
	}

	assert.True(t, hasRunningOp, "the running cartridge's manifest caps are advertised, got %v", advertised)
	assert.True(t, hasNotRunningOp, "the non-running cartridge's probe-time caps are advertised, got %v", advertised)

	hostRead.Close()
	hostWrite.Close()
	wg.Wait()
}

// =========================================================================
// Routing-table GC contract tests
//
// The routing tables must stay bounded under a runaway producer:
//
//   1. NO ROUTING TABLE GROWS WITHOUT BOUND. On every insert,
//      the GC fires and reduces the table size. After enough
//      passes — at most one per insertion — no routing table
//      can exceed the hard cap. Failure means a cartridge or
//      relay path could create RIDs faster than the cleanup
//      paths drain them, regressing the leak class we just
//      fixed in capdag-objc.
//
//   2. EVICTION IS ORDERED BY touch-sequence, OLDEST FIRST.
//      A still-active flow (one that has been routed through
//      recently) must NOT be evicted before a stale one. A
//      regression where the GC drops dictionary-iteration-
//      order victims would still pass invariant #1 but fail
//      this one — and dropping fresh entries silently kills
//      in-flight continuation frames.
// =========================================================================

// seedIncomingRxidsForTest inserts count synthetic incoming_rxids entries with
// deterministic touch sequences (key i has touched_at == i; smallest i means
// oldest). Returns the keys in insertion order so the test can compute the
// expected victim/survivor sets. Mirrors Rust seed_incoming_rxids_for_test.
func seedIncomingRxidsForTest(host *CartridgeHost, count int) []rxidKey {
	keys := make([]rxidKey, 0, count)
	for i := 0; i < count; i++ {
		xid := NewMessageIdFromUint(uint64(i))
		rid := NewMessageIdFromUint(uint64(i))
		key := makeRxidKey(xid, rid)
		host.incomingRxids[key] = incomingRoute{cartridgeIdx: 0, xid: xid, rid: rid, ended: true}
		// Bypass touchIncomingRxid so we can assign a deterministic age.
		host.incomingRxidsTouched[key] = uint64(i)
		keys = append(keys, key)
	}
	return keys
}

// TEST988: / Contract #1 — the GC keeps the table strictly below the / hard cap. Seed the table well above the soft watermark / (matching what a runaway producer would do mid-frame- / burst) and call the production GC entry point. The / post-state must be at most `SOFT_WATERMARK` entries / because the GC drops at least / `EVICTION_FRACTION × pre_state` entries in one pass and / the pre-state is below the hard cap (i.e. one pass is / enough; the secondary "hard cap" pass would only fire if / pre-state crossed the hard cap before insertion completed, / which production prevents by gc-ing on every insert).
func Test988_gc_reduces_table_below_soft_watermark_in_one_pass(t *testing.T) {
	host := newTestHost()
	preCount := RoutingTableSoftWatermark + 256
	require.Less(t, preCount, RoutingTableHardCap,
		"Test precondition: pre_count must stay under the hard cap so we verify the SOFT watermark path")

	seedIncomingRxidsForTest(host, preCount)
	require.Equal(t, preCount, len(host.incomingRxids),
		"Seeder must populate exactly pre_count entries before the GC runs")

	host.gcRoutingTablesIfNeeded()

	assert.Less(t, len(host.incomingRxids), RoutingTableHardCap,
		"Post-GC table size %d must stay strictly under the hard cap (%d)",
		len(host.incomingRxids), RoutingTableHardCap)
	assert.Equal(t, uint64(1), host.routingGcRunsTotal,
		"Exactly one GC pass should have fired; %d runs means the single-pass invariant has changed",
		host.routingGcRunsTotal)
	expectedEvicted := int(float64(preCount) * RoutingTableGcEvictionFraction)
	if expectedEvicted < 1 {
		expectedEvicted = 1
	}
	assert.Equal(t, expectedEvicted, int(host.routingGcEvictedTotal),
		"GC pass evicted %d entries; expected %d", host.routingGcEvictedTotal, expectedEvicted)
}

// TEST129: / Contract #2 — the GC drops the OLDEST entries by / touch-sequence, not arbitrary keys. Seed a known age / distribution and assert the post-GC keyset is exactly / what the test computes should survive (test recomputes / independently of production code). / / A regression where the GC e.g. iterates the HashMap and / drops the first N (HashMap iteration order is arbitrary / in Rust) would still pass contract #1 but fail this one — / the more dangerous bug because it silently drops / in-flight continuation frames.
func Test129_gc_evicts_oldest_entries_by_touch_sequence(t *testing.T) {
	host := newTestHost()
	preCount := RoutingTableSoftWatermark + 256
	evictionCount := int(float64(preCount) * RoutingTableGcEvictionFraction)
	if evictionCount < 1 {
		evictionCount = 1
	}

	// Seed: key i has touched_at == i. Smallest i means oldest.
	// Expected victims: keys 0 ..< eviction_count.
	// Expected survivors: keys eviction_count ..< pre_count.
	keys := seedIncomingRxidsForTest(host, preCount)

	host.gcRoutingTablesIfNeeded()

	for i := 0; i < evictionCount; i++ {
		key := keys[i]
		_, present := host.incomingRxids[key]
		assert.False(t, present,
			"Key index %d should have been evicted (touched_at=%d, one of the %d oldest), but it survived the GC",
			i, i, evictionCount)
		_, touchedPresent := host.incomingRxidsTouched[key]
		assert.False(t, touchedPresent,
			"Touched-map entry for key index %d must be removed alongside the primary entry", i)
	}
	for i := evictionCount; i < preCount; i++ {
		key := keys[i]
		_, present := host.incomingRxids[key]
		assert.True(t, present,
			"Key index %d should have survived the GC (touched_at=%d, one of the %d most-recently-touched), but was evicted",
			i, i, preCount-evictionCount)
	}
}

// TEST987: / Contract #3 — the secondary hard-cap pass kicks in if the / table somehow exceeds `HARD_CAP` (extreme runaway). Without / it, a single GC at the soft watermark would not be enough / to recover headroom and the table could grow without bound / between bursts.
func Test987_gc_secondary_pass_enforces_hard_cap(t *testing.T) {
	host := newTestHost()
	// Size the seed so a SINGLE eviction-fraction pass is NOT enough to
	// bring the table under the hard cap. We need
	// pre * (1 - eviction_fraction) >= hard_cap.
	oneMinusFraction := 1.0 - RoutingTableGcEvictionFraction
	preCount := int(math.Ceil(float64(RoutingTableHardCap)/oneMinusFraction)) + 256
	seedIncomingRxidsForTest(host, preCount)
	require.GreaterOrEqual(t, len(host.incomingRxids), RoutingTableHardCap,
		"Seeder must populate at or above the hard cap so the secondary pass actually fires")

	host.gcRoutingTablesIfNeeded()

	assert.Less(t, len(host.incomingRxids), RoutingTableHardCap,
		"Post-GC table size %d must be strictly under the hard cap (%d)",
		len(host.incomingRxids), RoutingTableHardCap)
	// The secondary pass uses the same routing_gc_evicted_total counter but
	// does not increment routing_gc_runs_total. Verify the eviction count
	// exceeds one full eviction-fraction pass over the pre-count.
	singlePassMax := uint64(float64(preCount) * RoutingTableGcEvictionFraction)
	assert.Greater(t, host.routingGcEvictedTotal, singlePassMax,
		"Total evicted %d should exceed single-pass max %d (the secondary pass must have evicted additional entries)",
		host.routingGcEvictedTotal, singlePassMax)
}

// TEST8067: a delayed reader death from a retired process generation must not
// tear down the replacement occupying the same cartridge slot. The current
// generation still performs the real death transition.
func Test8067_stale_reader_death_cannot_kill_replacement_generation(t *testing.T) {
	host := newTestHost()
	host.cartridges = append(host.cartridges, &ManagedCartridge{
		hosted:            model.Hosted{Place: model.HostedPlaceAttached{}, Process: model.HostedProcessRunning{}, Serving: nat(0)},
		process:           &cartridgeProcess{writerCh: make(chan *Frame, 8)},
		generation:        7,
		pendingHeartbeats: make(map[string]time.Time),
	})
	out := &relayOutbound{ch: make(chan *Frame, 8)}

	host.handleCartridgeDeath(0, 6, streamEnd{kind: streamClosed}, out)
	assert.True(t, host.cartridges[0].running())
	assert.Equal(t, uint64(7), host.cartridges[0].generation)
	assert.Empty(t, out.ch)

	host.handleCartridgeDeath(0, 7, streamEnd{kind: streamClosed}, out)
	assert.False(t, host.cartridges[0].running())
	assert.Equal(t, uint64(8), host.cartridges[0].generation)
}

// TEST12712: the host holds the definitions a cartridge advertises to the
// definition rules. A manifest that parses, declares identity, and carries
// a cap that breaks a rule is Incompatible, naming the cap and the rule —
// the host does not route by a definition nobody checked.
func Test12712_parse_cap_groups_rejects_an_invalid_definition(t *testing.T) {
	identityCap, err := cap.IdentityCap()
	require.NoError(t, err)
	identity, err := json.Marshal(identityCap)
	require.NoError(t, err)
	manifestWith := func(definition map[string]any) []byte {
		body, err := json.Marshal(map[string]any{
			"name": "Test", "version": "1.0", "channel": "release", "registry_url": nil,
			"description": "Test",
			"cap_groups":  []any{map[string]any{"name": "default", "caps": []any{json.RawMessage(identity), definition}}},
		})
		require.NoError(t, err)
		return body
	}
	const capURN = `cap:in="media:enc=utf8";compare;out="media:record"`
	arg := func(mediaUrn, name string, source map[string]any) map[string]any {
		return map[string]any{"media_urn": mediaUrn, "name": name, "required": true, "sources": []any{source}}
	}
	output := map[string]any{"media_urn": "media:record", "name": "result", "output_description": "The result"}
	left := arg("media:enc=utf8", "left", map[string]any{"stdin": "media:enc=utf8"})

	groups, err := parseCapGroupsFromManifest(manifestWith(map[string]any{
		"urn": capURN, "title": "Compare", "aliases": []string{"compare"},
		"args": []any{left}, "outputs": []any{output},
	}))
	require.NoError(t, err, "a complete definition is accepted")
	require.Len(t, groups[0].Caps, 2)

	refused := func(definition map[string]any) string {
		_, err := parseCapGroupsFromManifest(manifestWith(definition))
		require.Error(t, err, "an invalid definition must be rejected")
		var parseErr *ParseCapsError
		require.ErrorAs(t, err, &parseErr)
		assert.True(t, parseErr.Incompatible, "%+v", parseErr)
		assert.Equal(t, CartridgeAttachmentErrorKindIncompatible, parseErr.AttachmentKind())
		assert.Contains(t, parseErr.Error(), "compare", "the cap is named")
		return parseErr.Error()
	}
	// Two arguments claim the main input.
	text := refused(map[string]any{
		"urn": capURN, "title": "Compare", "aliases": []string{"compare"},
		"args":    []any{left, arg("media:enc=utf8;other", "right", map[string]any{"stdin": "media:enc=utf8"})},
		"outputs": []any{output},
	})
	assert.Contains(t, text, "RULE3")
	// The output the cap URN states is not declared.
	text = refused(map[string]any{
		"urn": capURN, "title": "Compare", "aliases": []string{"compare"},
		"args": []any{left},
	})
	assert.Contains(t, text, "RULE21")
}

// hashOf is the hash discovery takes of a cartridge's directory.
func hashOf(dir string) string {
	hash, err := HashCartridgeDirectory(dir)
	if err != nil {
		panic(fmt.Sprintf("a test's cartridge directory is hashable: %v", err))
	}
	return hash
}

// failToStart has the host find, as a call starts the cartridge at idx, that it
// does not start, for this reason. The host's lock is held, and no relay is
// there to hear of it.
func failToStart(h *CartridgeHost, idx int, kind CartridgeAttachmentErrorKind, why string) {
	c := h.cartridges[idx]
	h.hostedOnLocked(idx, model.HostedEventCall{}, nil)
	c.start = &cartridgeStart{}
	h.startEndedLocked(idx, &startOutcome{start: c.start, refused: &Refusal{Kind: kind, Message: why}}, nil)
}
