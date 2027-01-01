package bifaci

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cbor2 "github.com/fxamacker/cbor/v2"
	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// parsedCap is a cap URN a test names.
func parsedCap(text string) *urn.CapUrn {
	parsed, err := urn.NewCapUrnFromString(text)
	if err != nil {
		panic(fmt.Sprintf("a test's cap is a cap URN: %v", err))
	}
	return parsed
}

// testManifestWithCaps builds a RelayNotify-shaped manifest JSON map
// from a flat list of cap-URN strings. The wire schema embeds caps
// inside `installed_cartridges[*].cap_groups`, so this helper wraps
// the list in a single synthetic installed-cartridge entry. Test code
// stays compact while exercising the production payload shape.
//
// An empty cap-urn list produces an empty `installed_cartridges`
// array, matching the "host has no cartridges that passed the
// attachment checklist" wire state.
// testManifestCounter assigns each testManifestWithCaps call a unique
// `id`. Aggregate-capability tests register multiple slaves and expect
// each to appear as a distinct installed cartridge; under the new
// dedup-by-(id, version) rule, identical ids would silently collapse
// into a single entry, so each manifest must carry its own.
var testManifestCounter int64

const (
	testCapIdentity = standard.CapIdentity
	testCapEcho     = "cap:echo"
)

// testPoolStatesJSON builds a roster pools map for test stats: one at-rest
// singleton per cap (canonical URN) plus the mandatory `all` pool — the
// pool-map equivalent of the retired scalar handler_capacity.
func testPoolStatesJSON(capURNs []string) map[string]interface{} {
	atRest := func() map[string]interface{} {
		return map[string]interface{}{"declared": 0, "configured": 0, "active": 0, "queued": 0}
	}
	pools := map[string]interface{}{}
	for _, u := range capURNs {
		parsed, err := urn.NewCapUrnFromString(u)
		if err != nil {
			panic(fmt.Sprintf("test cap URN must parse: %v", err))
		}
		pools[parsed.String()] = atRest()
	}
	pools[PoolAll] = atRest()
	return pools
}

func testManifestWithCaps(capURNs []string) map[string]interface{} {
	id := atomic.AddInt64(&testManifestCounter, 1)
	if len(capURNs) == 0 {
		return map[string]interface{}{
			"discovered": true, "installed_cartridges": []interface{}{
				map[string]interface{}{
					"registry_url": nil,
					"channel":      "release",
					"id":           fmt.Sprintf("test-cartridge-%d", id),
					"version":      "0.0.0",
					"sha256":       "0000000000000000000000000000000000000000000000000000000000000000",
					"cap_groups":   []interface{}{},
					// v4: an advertised installed cartridge always carries its
					// runtime stats — the switch resolves admission
					// capacities from the pool map.
					"runtime_stats": map[string]interface{}{
						"running": false,
						"pools":   testPoolStatesJSON(nil),
					},
				},
			},
		}
	}
	groupCaps := make([]map[string]interface{}, 0, len(capURNs))
	for _, urn := range capURNs {
		groupCaps = append(groupCaps, map[string]interface{}{
			"urn":     urn,
			"title":   "test",
			"aliases": []interface{}{"test"},
			"args":    []interface{}{},
		})
	}
	return map[string]interface{}{
		"discovered": true, "installed_cartridges": []interface{}{
			map[string]interface{}{
				"registry_url": nil,
				"channel":      "release",
				"id":           fmt.Sprintf("test-cartridge-%d", id),
				"version":      "0.0.0",
				"sha256":       "0000000000000000000000000000000000000000000000000000000000000000",
				"runtime_stats": map[string]interface{}{
					"running": true,
					"pools":   testPoolStatesJSON(capURNs),
				},
				"cap_groups": []interface{}{
					map[string]interface{}{
						"name":         "test",
						"caps":         groupCaps,
						"adapter_urns": []interface{}{},
					},
				},
			},
		},
	}
}

// expectPolicy reads the frame a switch sends right after a master's first
// RelayNotify: its policy (12.2 §Policy).
func expectPolicy(t *testing.T, reader *FrameReader) bool {
	t.Helper()
	policy, err := reader.ReadFrame()
	if err != nil || policy == nil || policy.FrameType != FrameTypePolicy {
		t.Errorf("the frame after RelayNotify must be the switch's policy: %v %v", policy, err)
		return false
	}
	return true
}

// serveRelayHandshake sends the initial RelayNotify of one cartridge
// carrying capURNs, reads the switch's policy, and answers the switch's
// end-to-end identity probe by echoing the nonce back verbatim. It mirrors
// Rust's `slave_notify_with_identity` test helper: the constructor (and
// AddMaster) probe a master whenever it has an attached cartridge, with caps
// or without, so the slave MUST satisfy the probe before any further
// REQ/response traffic.
//
// On any I/O error it reports via t.Errorf and returns false so the
// caller's goroutine can bail out cleanly.
func serveRelayHandshake(t *testing.T, reader *FrameReader, writer *FrameWriter, capURNs []string) bool {
	t.Helper()
	return serveRelayHandshakeWith(t, reader, writer, testManifestWithCaps(capURNs))
}

// manifestHasAttachedCartridge reports whether a test manifest lists a
// cartridge with no attachment error: the switch probes a master's identity
// only then, addressed to the first such cartridge.
func manifestHasAttachedCartridge(manifest map[string]interface{}) bool {
	cartridges, _ := manifest["installed_cartridges"].([]interface{})
	for _, cartridge := range cartridges {
		if cartridge.(map[string]interface{})["attachment_error"] == nil {
			return true
		}
	}
	return false
}

// serveRelayHandshakeWith is serveRelayHandshake for a manifest built by the
// caller; it answers the identity probe when the manifest has an attached
// cartridge.
func serveRelayHandshakeWith(t *testing.T, reader *FrameReader, writer *FrameWriter, manifest map[string]interface{}) bool {
	t.Helper()
	return serveRelayHandshakeWithLimits(t, reader, writer, manifest, DefaultLimits())
}

// serveRelayHandshakeWithLimits is serveRelayHandshakeWith announcing limits
// in the RelayNotify.
func serveRelayHandshakeWithLimits(t *testing.T, reader *FrameReader, writer *FrameWriter, manifest map[string]interface{}, limits Limits) bool {
	t.Helper()
	manifestJSON, _ := json.Marshal(manifest)
	if err := SendNotify(writer, manifestJSON, limits); err != nil {
		t.Errorf("serveRelayHandshake: SendNotify: %v", err)
		return false
	}
	// The switch's policy comes first, before the identity probe or anything
	// routed (12.2 §Policy).
	policy, err := reader.ReadFrame()
	if err != nil || policy == nil || policy.FrameType != FrameTypePolicy {
		t.Errorf("serveRelayHandshake: the frame after RelayNotify must be the switch's policy: %v %v", policy, err)
		return false
	}
	if !manifestHasAttachedCartridge(manifest) {
		// No cartridge attached — the switch has nothing to probe.
		return true
	}

	// Read identity REQ.
	req, err := reader.ReadFrame()
	if err != nil || req == nil {
		t.Errorf("serveRelayHandshake: expected identity REQ: %v", err)
		return false
	}
	if req.FrameType != FrameTypeReq {
		t.Errorf("serveRelayHandshake: first frame after RelayNotify must be identity REQ, got %d", req.FrameType)
		return false
	}

	// Read request body: STREAM_START → CHUNK(s) → STREAM_END → END.
	var payload []byte
	for {
		f, err := reader.ReadFrame()
		if err != nil || f == nil {
			t.Errorf("serveRelayHandshake: expected frame during identity request: %v", err)
			return false
		}
		if f.FrameType == FrameTypeStreamStart || f.FrameType == FrameTypeStreamEnd {
			continue
		}
		if f.FrameType == FrameTypeChunk {
			payload = append(payload, f.Payload...)
			continue
		}
		if f.FrameType == FrameTypeEnd {
			break
		}
		t.Errorf("serveRelayHandshake: unexpected frame type during identity request: %d", f.FrameType)
		return false
	}

	// Echo response: STREAM_START → CHUNK → STREAM_END → END, on the routing id
	// the question came with. The payload is echoed verbatim — the switch
	// CBOR-decodes each chunk back to the nonce.
	streamId := "identity-echo"
	for _, frame := range []*Frame{
		NewStreamStart(req.Id, streamId, "media:", nil),
		NewChunk(req.Id, streamId, 0, payload, 0, ComputeChecksum(payload)),
		NewStreamEnd(req.Id, streamId, 1),
		NewEnd(req.Id, nil),
	} {
		frame.RoutingId = req.RoutingId
		if err := writer.WriteFrame(frame); err != nil {
			t.Errorf("serveRelayHandshake: write %v: %v", frame.FrameType, err)
			return false
		}
	}
	return true
}

// joinedSwitch is NewRelaySwitch, waiting until every host it was given is
// ready: joining itself waits for no host's answer.
func joinedSwitch(sockets []SocketPair, policy HostPolicy) (*RelaySwitch, error) {
	sw, err := NewRelaySwitch(sockets, policy)
	if err != nil {
		return nil, err
	}
	for idx := range sockets {
		if err := awaitReady(sw, idx); err != nil {
			return nil, err
		}
	}
	return sw, nil
}

// joinHost is AddMaster, waiting until the host is ready.
func joinHost(sw *RelaySwitch, pair SocketPair) (int, error) {
	idx, err := sw.AddMaster(pair)
	if err != nil {
		return idx, err
	}
	return idx, awaitReady(sw, idx)
}

func awaitReady(sw *RelaySwitch, idx int) error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		sw.mu.Lock()
		why := sw.masters[idx].waitingReason()
		sw.mu.Unlock()
		if why == "" {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("host %d is not ready: %s", idx, why)
		}
		time.Sleep(time.Millisecond)
	}
}

// TEST7199: Every RelayNotify carries all four limits as positive integers: a
// master whose first RelayNotify says max_chunk 0 is not taken (NewRelaySwitch
// fails naming max_chunk), and a later RelayNotify missing initial_credit is a
// protocol error naming it, leaving the limits the master last announced.
func Test7199_relay_notify_limits_required_every_time(t *testing.T) {
	notifyWith := func(change func(map[string]interface{})) *Frame {
		manifest, _ := json.Marshal(testManifestWithCaps(nil))
		frame := NewRelayNotify(manifest, DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit)
		change(frame.Meta)
		return frame
	}

	// Each master has pipes of its own: a master's goroutine reads only the
	// pipe it was given, never one a later master was given.
	refusedRead, refusedSlaveWrite := net.Pipe()
	refusedSlaveRead, refusedWrite := net.Pipe()
	go func() {
		writer := NewFrameWriter(refusedSlaveWrite)
		_ = writer.WriteFrame(notifyWith(func(m map[string]interface{}) { m["max_chunk"] = 0 }))
		_, _ = io.Copy(io.Discard, refusedSlaveRead)
	}()
	_, err := NewRelaySwitch([]SocketPair{{ID: "m0", Read: refusedRead, Write: refusedWrite}}, HostPolicy{Network: NetworkPolicyFull})
	require.Error(t, err, "a master announcing max_chunk 0 must not be taken")
	assert.Contains(t, err.Error(), "max_chunk")
	refusedRead.Close()
	refusedWrite.Close()

	takenRead, takenSlaveWrite := net.Pipe()
	takenSlaveRead, takenWrite := net.Pipe()
	sent, joined, mended := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		reader := NewFrameReader(takenSlaveRead)
		writer := NewFrameWriter(takenSlaveWrite)
		if !serveRelayHandshake(t, reader, writer, nil) {
			return
		}
		<-joined
		_ = writer.WriteFrame(notifyWith(func(m map[string]interface{}) { delete(m, "initial_credit") }))
		close(sent)
		<-mended
		_ = writer.WriteFrame(notifyWith(func(map[string]interface{}) {}))
		_, _ = io.Copy(io.Discard, takenSlaveRead)
	}()
	sw, err := joinedSwitch([]SocketPair{{ID: "m0", Read: takenRead, Write: takenWrite}}, HostPolicy{Network: NetworkPolicyFull})
	require.NoError(t, err, "a master announcing every limit is taken")
	announced := sw.Limits()
	close(joined)
	select {
	case <-sent:
	case <-time.After(5 * time.Second):
		t.Fatal("the master never sent its second RelayNotify")
	}
	_, err = sw.ReadFromMasters()
	require.Error(t, err, "a RelayNotify missing initial_credit must be a protocol error")
	assert.Contains(t, err.Error(), "initial_credit")
	assert.Equal(t, announced, sw.Limits(), "the limits last announced are kept")
	_, why := hostReadyAndWhy(sw, 0)
	assert.Contains(t, why, "initial_credit", "its host is not ready until it announces again")
	close(mended)
	require.NoError(t, awaitReady(sw, 0), "the next well-formed one makes it ready")
	takenRead.Close()
	takenWrite.Close()
}

// TEST7193: a peer request takes no router admission permit. With the serving
// cartridge's `all` pool at capacity one and that one permit held by an engine
// call, a peer REQ for the same cap from another master's cartridge still
// reaches the serving master at once, while a second engine call stays queued.
func Test7193_peer_request_takes_no_admission_permit(t *testing.T) {
	const served = `cap:in="media:void";test;out="media:void"`
	engineRead0, slaveWrite0 := net.Pipe()
	slaveRead0, engineWrite0 := net.Pipe()
	engineRead1, slaveWrite1 := net.Pipe()
	slaveRead1, engineWrite1 := net.Pipe()
	engineSeen := make(chan struct{})
	peerSeen := make(chan *Frame, 1)
	sendPeer := make(chan struct{})

	go func() {
		reader := NewFrameReader(slaveRead0)
		writer := NewFrameWriter(slaveWrite0)
		capacityOne := testManifestWithCaps([]string{testCapIdentity, served})
		stats := capacityOne["installed_cartridges"].([]interface{})[0].(map[string]interface{})["runtime_stats"].(map[string]interface{})
		stats["pools"].(map[string]interface{})[PoolAll] = map[string]interface{}{"declared": 1, "configured": 1, "active": 0, "queued": 0}
		if !serveRelayHandshakeWith(t, reader, writer, capacityOne) {
			return
		}
		reqs := 0
		for {
			frame, err := reader.ReadFrame()
			if err != nil || frame == nil {
				return
			}
			if frame.FrameType != FrameTypeReq {
				continue
			}
			reqs++
			switch reqs {
			case 1:
				close(engineSeen)
			case 2:
				peerSeen <- frame
			}
		}
	}()
	go func() {
		reader := NewFrameReader(slaveRead1)
		writer := NewFrameWriter(slaveWrite1)
		if !serveRelayHandshake(t, reader, writer, []string{testCapIdentity}) {
			return
		}
		<-sendPeer
		if err := writer.WriteFrame(NewReq(NewMessageIdRandom(), served, nil, "application/cbor")); err != nil {
			t.Errorf("the peer REQ could not be written: %v", err)
			return
		}
		_, _ = io.Copy(io.Discard, slaveRead1)
	}()

	sw, err := joinedSwitch([]SocketPair{
		{ID: "server", Read: engineRead0, Write: engineWrite0},
		{ID: "caller", Read: engineRead1, Write: engineWrite1},
	}, HostPolicy{Network: NetworkPolicyFull})
	require.NoError(t, err)
	// The switch routes a peer REQ as it reads the masters.
	go func() {
		for {
			if _, err := sw.ReadFromMasters(); err != nil {
				return
			}
		}
	}()

	require.NoError(t, sw.SendToMaster(NewReq(NewMessageIdRandom(), served, nil, "application/cbor"), nil))
	select {
	case <-engineSeen:
	case <-time.After(5 * time.Second):
		t.Fatal("the first engine call never reached the serving master")
	}
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- sw.SendToMaster(NewReq(NewMessageIdRandom(), served, nil, "application/cbor"), nil)
	}()
	select {
	case err := <-secondDone:
		t.Fatalf("the second engine call must wait for the one permit, it returned %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	close(sendPeer)
	select {
	case peer := <-peerSeen:
		require.NotNil(t, peer.Cap, "the peer REQ reaches the serving master")
		peerCap, err := urn.NewCapUrnFromString(*peer.Cap)
		require.NoError(t, err)
		servedCap, err := urn.NewCapUrnFromString(served)
		require.NoError(t, err)
		assert.True(t, peerCap.IsEquivalent(servedCap), "the peer REQ names the served cap: %s", *peer.Cap)
	case <-time.After(2 * time.Second):
		t.Fatal("a peer request must not wait for an admission permit")
	}
	select {
	case err := <-secondDone:
		t.Fatalf("the second engine call is still queued, it returned %v", err)
	default:
	}
}

// TEST7420: one master carries two cartridges that serve one cap. Each call
// is addressed to the cartridge the router chooses, the first attached, by its
// full identity, and admitted against that cartridge's pools: with its `all`
// pool of one held, a second call waits, though the other cartridge's pool is
// free.
func Test7420_two_cartridges_on_one_master_serve_one_cap_and_each_call_is_addressed_and_admitted_on_the_chosen_one(t *testing.T) {
	const served = `cap:in="media:void";stamp;out="media:void"`
	cartridge := func(id, sha string, all int) map[string]interface{} {
		pools := testPoolStatesJSON([]string{testCapIdentity, served})
		pools[PoolAll] = map[string]interface{}{"declared": all, "configured": all, "active": 0, "queued": 0}
		return map[string]interface{}{
			"registry_url": nil,
			"channel":      "release",
			"id":           id,
			"version":      "1.0.0",
			"sha256":       sha,
			"runtime_stats": map[string]interface{}{
				"running": true,
				"pools":   pools,
			},
			"cap_groups": []interface{}{
				map[string]interface{}{
					"name": "stamp",
					"caps": []interface{}{
						map[string]interface{}{"urn": testCapIdentity, "title": "identity", "aliases": []interface{}{"identity"}, "args": []interface{}{}},
						map[string]interface{}{"urn": served, "title": "stamp", "aliases": []interface{}{"stamp"}, "args": []interface{}{}},
					},
					"adapter_urns": []interface{}{},
				},
			},
		}
	}
	firstSha := strings.Repeat("a", 64)
	roster := map[string]interface{}{
		"discovered": true, "installed_cartridges": []interface{}{
			cartridge("stamper-a", firstSha, 1),
			cartridge("stamper-b", strings.Repeat("b", 64), 8),
		},
	}

	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()
	reqs := make(chan *Frame, 4)
	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		if !serveRelayHandshakeWith(t, reader, writer, roster) {
			return
		}
		for {
			frame, err := reader.ReadFrame()
			if err != nil || frame == nil {
				return
			}
			if frame.FrameType == FrameTypeReq {
				reqs <- frame
			}
		}
	}()

	sw, err := joinedSwitch([]SocketPair{{ID: "host", Read: engineRead, Write: engineWrite}}, HostPolicy{Network: NetworkPolicyFull})
	require.NoError(t, err)

	require.NoError(t, sw.SendToMaster(NewReq(NewMessageIdRandom(), served, nil, "application/cbor"), nil))
	var first *Frame
	select {
	case first = <-reqs:
	case <-time.After(5 * time.Second):
		t.Fatal("the first call never reached the master")
	}
	target, named, err := takeTargetCartridge(first)
	require.NoError(t, err)
	require.True(t, named, "the switch names the cartridge the call is addressed to")
	assert.True(t, target.Equal(CartridgeAddress{Channel: CartridgeChannelRelease, Id: "stamper-a", Version: "1.0.0", Sha256: firstSha}),
		"the call is addressed to the first attached cartridge, got %s", target)

	secondDone := make(chan error, 1)
	go func() {
		secondDone <- sw.SendToMaster(NewReq(NewMessageIdRandom(), served, nil, "application/cbor"), nil)
	}()
	select {
	case err := <-secondDone:
		t.Fatalf("the second call must wait for the chosen cartridge's one permit, though the other cartridge is free; it returned %v", err)
	case <-reqs:
		t.Fatal("no second call reaches the master while the chosen cartridge's permit is held")
	case <-time.After(200 * time.Millisecond):
	}
}

func ownCap(id string) string {
	return fmt.Sprintf(`cap:in="media:void";test-%s;out="media:void"`, id)
}

// scriptedHost is a connected host a test plays: it announces what it is told
// and answers a question the way said for its cartridge. askedOf gives the
// cartridges asked, in order.
type numberedFrame struct {
	rid  string
	what string
}

type scriptedHost struct {
	pair    SocketPair
	rows    []map[string]interface{}
	askedOf chan string
	lock    sync.Mutex
	writer  *FrameWriter
	// numbered gives each frame of a request the host was sent, with its number.
	numbered chan numberedFrame
	// saysFirst, when set, is what the host announces before it answers the
	// question put through the cartridge id.
	saysFirst func(id string)
	// hangUp closes the host's end of its connection.
	hangUp func()
}

// How a scripted host answers a question put through one of its cartridges: an
// echo, silence, or an ERR of that code.
const (
	hostEchoes = "echo"
	hostSilent = "silent"
)

// hostOf is a connected host holding the cartridges ids, in this attach order,
// each serving identity and a cap of its own name. answers says how it answers
// a question put through each. It attaches every one as it joins (joinsWith),
// or nothing until announce.
func hostOf(t *testing.T, slot string, ids []string, answers map[string]string, joinsWith bool) *scriptedHost {
	t.Helper()
	engineRead, slaveWrite := createSocketPair(t)
	slaveRead, engineWrite := createSocketPair(t)
	host := &scriptedHost{
		pair:     SocketPair{ID: slot, Read: engineRead, Write: engineWrite},
		askedOf:  make(chan string, 64),
		numbered: make(chan numberedFrame, 256),
		writer:   NewFrameWriter(slaveWrite),
		hangUp: func() {
			slaveWrite.Close()
			slaveRead.Close()
		},
	}
	for number, id := range ids {
		var held map[string]interface{}
		require.NoError(t, json.Unmarshal(deferredIdentityNotify([]string{testCapIdentity, ownCap(id)}), &held))
		row := held["installed_cartridges"].([]interface{})[0].(map[string]interface{})
		row["id"], row["sha256"] = id, fmt.Sprintf("%064x", number)
		host.rows = append(host.rows, row)
	}
	first := host.rows
	if !joinsWith {
		first = nil
	}
	go func() {
		host.announce(t, first)
		reader := NewFrameReader(slaveRead)
		if !expectPolicy(t, reader) {
			return
		}
		var call *Frame
		var nonce []byte
		for {
			frame, err := reader.ReadFrame()
			if err != nil || frame == nil {
				return
			}
			if frame.IsFlowFrame() {
				host.numbered <- numberedFrame{frame.Id.ToString(), fmt.Sprintf("%v %d", frame.FrameType, frame.Seq)}
			}
			switch frame.FrameType {
			case FrameTypeReq:
				call, nonce = frame, nil
			case FrameTypeChunk:
				nonce = append(nonce, frame.Payload...)
			case FrameTypeEnd:
				target, _, err := takeTargetCartridge(call)
				if err != nil {
					t.Errorf("a question names its cartridge: %v", err)
					return
				}
				host.askedOf <- target.Id
				if host.saysFirst != nil {
					host.saysFirst(target.Id)
				}
				host.answer(call, nonce, answers[target.Id], target.Id+" is broken")
			}
		}
	}()
	return host
}

func (h *scriptedHost) send(frames ...*Frame) {
	h.lock.Lock()
	defer h.lock.Unlock()
	for _, frame := range frames {
		if h.writer.WriteFrame(frame) != nil {
			return
		}
	}
}

// announce announces rows, and nothing else, as installed.
func (h *scriptedHost) announce(t *testing.T, rows []map[string]interface{}) {
	t.Helper()
	if rows == nil {
		rows = []map[string]interface{}{}
	}
	payload, err := json.Marshal(map[string]interface{}{"discovered": true, "installed_cartridges": rows})
	if err != nil {
		t.Errorf("announce: %v", err)
		return
	}
	limits := DefaultLimits()
	h.send(NewRelayNotify(payload, limits.MaxFrame, limits.MaxChunk, limits.MaxReorderBuffer, limits.InitialCredit))
}

// refused is the cartridge id as the host announces it once it refuses it.
func (h *scriptedHost) refused(id, why string) map[string]interface{} {
	for _, row := range h.rows {
		if row["id"] == id {
			changed := map[string]interface{}{"declared_caps": []string{testCapIdentity, ownCap(id)}}
			for k, v := range row {
				changed[k] = v
			}
			delete(changed, "cap_groups")
			changed["attachment_error"] = map[string]interface{}{"kind": "identity_rejected", "message": why, "detected_at_unix_seconds": 7}
			return changed
		}
	}
	panic("the host holds no " + id)
}

func (h *scriptedHost) answer(call *Frame, nonce []byte, how, why string) {
	var frames []*Frame
	switch how {
	case hostSilent:
		return
	case hostEchoes:
		frames = []*Frame{
			NewStreamStart(call.Id, "echo", "media:", nil),
			NewChunk(call.Id, "echo", 0, nonce, 0, ComputeChecksum(nonce)),
			NewStreamEnd(call.Id, "echo", 1),
			NewEnd(call.Id, nil),
		}
	default:
		frames = []*Frame{NewErr(call.Id, how, AttributionClassEnvironment, why, nil)}
	}
	for _, frame := range frames {
		frame.RoutingId = call.RoutingId
	}
	h.send(frames...)
}

// switchWithAHost is a switch made with a host, as one must be, asking by clock;
// that host runs, and is not what is tested.
func switchWithAHost(t *testing.T, clock hostClock) *RelaySwitch {
	t.Helper()
	base := hostOf(t, "base", []string{"base"}, map[string]string{"base": hostEchoes}, true)
	sw, err := newRelaySwitch([]SocketPair{base.pair}, HostPolicy{Network: NetworkPolicyFull}, clock)
	require.NoError(t, err)
	require.NoError(t, awaitReady(sw, 0))
	return sw
}

// servesOwnCap reports whether the switch reaches the cartridge id by its cap.
func servesOwnCap(sw *RelaySwitch, id string) bool {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	_, err := sw.findMasterForCap(parsedCap(ownCap(id)), nil)
	return err == nil
}

func failureOf(t *testing.T, sw *RelaySwitch, id string) *CartridgeAttachmentError {
	t.Helper()
	for _, row := range sw.InstalledCartridges() {
		if row.Id == id {
			return row.AttachmentError
		}
	}
	t.Fatalf("the host lists %s", id)
	return nil
}

func recordOf(t *testing.T, sw *RelaySwitch, id string) InstalledCartridgeRecord {
	t.Helper()
	for _, row := range sw.InstalledCartridges() {
		if row.Id == id {
			return row
		}
	}
	t.Fatalf("the host lists %s", id)
	return InstalledCartridgeRecord{}
}

// quick is a clock on which a test sees what takes a person's host seconds.
var quick = hostClock{askNext: 150 * time.Millisecond, silence: 5 * time.Second}

// TEST25061: a host whose first cartridge it refuses serves the others. The
// host says what it refuses, and why, before it answers the question; that
// answer proves the host, and the refused one's record stands as the host gave
// it: the switch writes nothing of its own.
func Test25061_a_host_that_refuses_the_cartridge_asked_serves_the_others(t *testing.T) {
	host := hostOf(t, "host", []string{"one", "two"}, map[string]string{"one": "CARTRIDGE_REFUSED", "two": hostSilent}, false)
	host.saysFirst = func(id string) {
		if id == "one" {
			host.announce(t, []map[string]interface{}{host.refused("one", "it is broken"), host.rows[1]})
		}
	}
	sw := switchWithAHost(t, standardHostClock)
	idx, err := sw.AddMaster(host.pair)
	require.NoError(t, err)
	host.announce(t, host.rows)
	require.Equal(t, "one", <-host.askedOf, "the first attached one is asked")

	require.Eventually(t, func() bool { return servesOwnCap(sw, "two") }, 5*time.Second, time.Millisecond, "a refusal of one cartridge is the host's answer")
	assert.False(t, servesOwnCap(sw, "one"))
	assert.Equal(t, &CartridgeAttachmentError{
		Kind: CartridgeAttachmentErrorKindIdentityRejected, Message: "it is broken", DetectedAtUnixSeconds: 7,
	}, recordOf(t, sw, "one").AttachmentError)
	assert.Len(t, recordOf(t, sw, "one").DeclaredCaps, 2)
	assert.True(t, servesOwnCap(sw, "two"))
	ready, _ := hostReadyAndWhy(sw, idx)
	assert.True(t, ready)
}

// TEST25062: what a host attaches after it joined with nothing is asked and
// routed, and its last announcement is what is so: a cartridge it refused once,
// as it was asked too, is routed as soon as it attaches it again.
func Test25062_the_last_announcement_of_a_running_host_is_what_is_routed(t *testing.T) {
	host := hostOf(t, "host", []string{"one", "two"}, map[string]string{"one": "CARTRIDGE_UNAVAILABLE", "two": hostEchoes}, false)
	sw := switchWithAHost(t, standardHostClock)
	idx, err := joinHost(sw, host.pair)
	require.NoError(t, err)
	require.Equal(t, 1, idx, "beside the host the switch was made with")
	assert.Empty(t, host.askedOf, "a host with nothing attached is ready and is asked nothing")

	host.announce(t, host.rows)
	require.Eventually(t, func() bool { return servesOwnCap(sw, "one") && servesOwnCap(sw, "two") }, 5*time.Second, time.Millisecond)
	host.announce(t, []map[string]interface{}{host.refused("one", "it is broken"), host.rows[1]})
	require.Eventually(t, func() bool { return !servesOwnCap(sw, "one") }, 5*time.Second, time.Millisecond)
	assert.True(t, servesOwnCap(sw, "two"))
	host.announce(t, host.rows)
	require.Eventually(t, func() bool { return servesOwnCap(sw, "one") }, 5*time.Second, time.Millisecond, "a refusal does not outlast the host's word")
	assert.Len(t, host.askedOf, 1, "a host that has answered is not asked again")
}

// TEST7424: a host is asked by its attached cartridges in turn. One that is
// silent holds nothing up past the interval: the next is asked as well, and
// what it answers makes the host ready.
func Test7424_a_host_is_asked_by_its_attached_cartridges_in_turn(t *testing.T) {
	host := hostOf(t, "host", []string{"hangs", "runs", "last"}, map[string]string{"hangs": hostSilent, "runs": hostEchoes, "last": hostEchoes}, true)
	sw := switchWithAHost(t, quick)
	idx, err := sw.AddMaster(host.pair)
	require.NoError(t, err, "joining waits for no answer")
	require.Equal(t, "hangs", <-host.askedOf)
	ready, why := hostReadyAndWhy(sw, idx)
	assert.False(t, ready)
	assert.Contains(t, why, "has not answered yet")
	require.Equal(t, "runs", <-host.askedOf)
	require.Eventually(t, func() bool { return servesOwnCap(sw, "last") }, 5*time.Second, time.Millisecond)
	time.Sleep(2 * quick.askNext)
	assert.Empty(t, host.askedOf, "a host that has answered is asked no more")
}

// TEST25150: a host whose every cartridge answers with an error that is not its
// host's refusal of it is not ready, and says why for each; asked again later,
// it is ready as soon as one answers.
func Test25150_a_host_that_gives_no_answer_is_not_ready_says_why_and_is_asked_again(t *testing.T) {
	answers := map[string]string{"one": "PROTOCOL_VIOLATION", "two": "CARTRIDGE_NOT_FOUND"}
	host := hostOf(t, "host", []string{"one", "two"}, answers, true)
	sw := switchWithAHost(t, quick)
	idx, err := sw.AddMaster(host.pair)
	require.NoError(t, err)
	require.Equal(t, "one", <-host.askedOf)
	require.Equal(t, "two", <-host.askedOf, "the next is asked at once when one gave no answer")
	require.Eventually(t, func() bool {
		_, why := hostReadyAndWhy(sw, idx)
		return strings.Contains(why, "[PROTOCOL_VIOLATION] one is broken") && strings.Contains(why, "[CARTRIDGE_NOT_FOUND] two is broken") &&
			!strings.Contains(why, "has not answered yet")
	}, 5*time.Second, time.Millisecond, "every reason is said")
	assert.False(t, servesOwnCap(sw, "one"))
	assert.Nil(t, recordOf(t, sw, "one").AttachmentError, "the cartridge's record is its host's")

	require.Equal(t, "one", <-host.askedOf, "the questions begin again")
}

// TEST25151: an answer that comes after the next was asked as well still counts.
func Test25151_a_late_echo_counts(t *testing.T) {
	host := hostOf(t, "host", []string{"slow", "hangs"}, map[string]string{"slow": hostSilent, "hangs": hostSilent}, false)
	sw := switchWithAHost(t, quick)
	idx, err := sw.AddMaster(host.pair)
	require.NoError(t, err)
	host.announce(t, host.rows)
	require.Equal(t, "slow", <-host.askedOf)
	sw.mu.Lock()
	question := sw.masters[idx].host.questions[CartridgeAddressOf(&sw.masters[idx].installedCartridges[0]).String()]
	sw.mu.Unlock()
	require.NotNil(t, question)
	require.Equal(t, "hangs", <-host.askedOf)

	call := NewReq(question.key.Rid, testCapIdentity, nil, "application/cbor")
	call.RoutingId = &question.key.Xid
	nonce, err := cbor2.Marshal(identityNonce())
	require.NoError(t, err)
	host.answer(call, nonce, hostEchoes, "")
	require.NoError(t, awaitReady(sw, idx))
	assert.True(t, servesOwnCap(sw, "hangs"))
}

// TEST25152: an announcement that cannot be read makes its host not ready, with
// why, whether it is the first on the connection or a later one, and the next
// that can be read makes it what it says.
func Test25152_a_malformed_announcement_holds_until_a_well_formed_one(t *testing.T) {
	host := hostOf(t, "host", []string{"one"}, map[string]string{"one": hostEchoes}, false)
	sw := switchWithAHost(t, quick)
	idx, err := joinHost(sw, host.pair)
	require.NoError(t, err)
	host.announce(t, host.rows)
	require.Eventually(t, func() bool { return servesOwnCap(sw, "one") }, 5*time.Second, time.Millisecond)

	both := host.refused("one", "why")
	both["cap_groups"] = host.rows[0]["cap_groups"]
	host.announce(t, []map[string]interface{}{both})
	require.Eventually(t, func() bool { return !servesOwnCap(sw, "one") }, 5*time.Second, time.Millisecond)
	_, why := hostReadyAndWhy(sw, idx)
	assert.Contains(t, why, "carries both `attachment_error` and `cap_groups`")
	assert.Nil(t, recordOf(t, sw, "one").AttachmentError, "the inventory keeps what was last said")
	host.announce(t, host.rows)
	require.Eventually(t, func() bool { return servesOwnCap(sw, "one") }, 5*time.Second, time.Millisecond)

	// The first one on a connection: the host joins, not ready.
	engineRead, slaveWrite := createSocketPair(t)
	_, engineWrite := createSocketPair(t)
	go func() {
		_ = SendNotify(NewFrameWriter(slaveWrite), []byte(`{"installed_cartridges":[]}`), DefaultLimits())
	}()
	idx, err = sw.AddMaster(SocketPair{ID: "unreadable", Read: engineRead, Write: engineWrite})
	require.NoError(t, err)
	ready, why := hostReadyAndWhy(sw, idx)
	assert.False(t, ready)
	assert.Contains(t, why, "discovered")
}

// TEST426: Single master REQ/response routing
func Test426_relay_switch_single_master_req_response(t *testing.T) {
	// Create socket pairs
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	// Spawn mock slave - no sync needed, NewRelaySwitch reads the notify
	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)

		if !serveRelayHandshake(t, reader, writer, []string{testCapEcho}) {
			return
		}

		// Read REQ and send response
		frame, err := reader.ReadFrame()
		if err != nil || frame == nil {
			return
		}
		if frame.FrameType == FrameTypeReq {
			response := NewEnd(frame.Id, []byte{42})
			response.RoutingId = frame.RoutingId
			writer.WriteFrame(response)
		}
	}()

	// Create RelaySwitch - this reads the RelayNotify from the goroutine
	sw, err := joinedSwitch([]SocketPair{{ID: "test-master-0", Read: engineRead, Write: engineWrite}}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("Failed to create RelaySwitch: %v", err)
	}

	// Send REQ
	req := NewReq(
		NewMessageIdFromUint(1),
		testCapEcho,
		[]byte{1, 2, 3},
		"text/plain",
	)
	if err := sw.SendToMaster(req, nil); err != nil {
		t.Fatalf("Failed to send request: %v", err)
	}

	// Read response
	response, err := sw.ReadFromMasters()
	if err != nil {
		t.Fatalf("Failed to read response: %v", err)
	}
	if response.FrameType != FrameTypeEnd {
		t.Errorf("Expected END frame, got %d", response.FrameType)
	}
	if response.Id.ToString() != NewMessageIdFromUint(1).ToString() {
		t.Errorf("ID mismatch")
	}
	if len(response.Payload) != 1 || response.Payload[0] != 42 {
		t.Errorf("Payload mismatch: %v", response.Payload)
	}
}

// TEST427: Multi-master cap routing
func Test427_relay_switch_multi_master_cap_routing(t *testing.T) {
	engineRead1, slaveWrite1 := net.Pipe()
	slaveRead1, engineWrite1 := net.Pipe()
	engineRead2, slaveWrite2 := net.Pipe()
	slaveRead2, engineWrite2 := net.Pipe()

	// Spawn slave 1 (echo)
	go func() {
		reader := NewFrameReader(slaveRead1)
		writer := NewFrameWriter(slaveWrite1)

		if !serveRelayHandshake(t, reader, writer, []string{testCapEcho}) {
			return
		}

		for {
			frame, err := reader.ReadFrame()
			if err != nil || frame == nil {
				return
			}
			if frame.FrameType == FrameTypeReq {
				response := NewEnd(frame.Id, []byte{1})
				response.RoutingId = frame.RoutingId
				writer.WriteFrame(response)
			}
		}
	}()

	// Spawn slave 2 (double)
	go func() {
		reader := NewFrameReader(slaveRead2)
		writer := NewFrameWriter(slaveWrite2)

		if !serveRelayHandshake(t, reader, writer, []string{`cap:in="media:void";double;out="media:void"`}) {
			return
		}

		for {
			frame, err := reader.ReadFrame()
			if err != nil || frame == nil {
				return
			}
			if frame.FrameType == FrameTypeReq {
				response := NewEnd(frame.Id, []byte{2})
				response.RoutingId = frame.RoutingId
				writer.WriteFrame(response)
			}
		}
	}()

	sw, err := joinedSwitch([]SocketPair{
		{ID: "test-master-1", Read: engineRead1, Write: engineWrite1},
		{ID: "test-master-2", Read: engineRead2, Write: engineWrite2},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("Failed to create RelaySwitch: %v", err)
	}

	// Send REQ for echo
	req1 := NewReq(
		NewMessageIdFromUint(1),
		testCapEcho,
		[]byte{},
		"text/plain",
	)
	sw.SendToMaster(req1, nil)
	resp1, _ := sw.ReadFromMasters()
	if len(resp1.Payload) != 1 || resp1.Payload[0] != 1 {
		t.Errorf("Expected payload [1], got %v", resp1.Payload)
	}

	// Send REQ for double
	req2 := NewReq(
		NewMessageIdFromUint(2),
		`cap:in="media:void";double;out="media:void"`,
		[]byte{},
		"text/plain",
	)
	sw.SendToMaster(req2, nil)
	resp2, _ := sw.ReadFromMasters()
	if len(resp2.Payload) != 1 || resp2.Payload[0] != 2 {
		t.Errorf("Expected payload [2], got %v", resp2.Payload)
	}
}

// TEST428: Unknown cap returns error
func Test428_relay_switch_unknown_cap_returns_error(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)

		if !serveRelayHandshake(t, reader, writer, []string{testCapEcho}) {
			return
		}

		// Keep reading to prevent blocking
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	sw, err := joinedSwitch([]SocketPair{{ID: "test-master-3", Read: engineRead, Write: engineWrite}}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("Failed to create RelaySwitch: %v", err)
	}

	// Send REQ for unknown cap
	req := NewReq(
		NewMessageIdFromUint(1),
		`cap:in="media:void";unknown;out="media:void"`,
		[]byte{},
		"text/plain",
	)

	err = sw.SendToMaster(req, nil)
	if err == nil {
		t.Fatal("Expected error, got nil")
	}
	if _, ok := err.(*RelaySwitchError); !ok {
		t.Errorf("Expected RelaySwitchError, got %T", err)
	}
}

// TEST429: Cap routing logic (find_master_for_cap)
func Test429_relay_switch_find_master_for_cap(t *testing.T) {
	engineRead1, slaveWrite1 := net.Pipe()
	slaveRead1, engineWrite1 := net.Pipe()
	engineRead2, slaveWrite2 := net.Pipe()
	slaveRead2, engineWrite2 := net.Pipe()

	go func() {
		reader := NewFrameReader(slaveRead1)
		writer := NewFrameWriter(slaveWrite1)
		if !serveRelayHandshake(t, reader, writer, []string{testCapEcho}) {
			return
		}
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	go func() {
		reader := NewFrameReader(slaveRead2)
		writer := NewFrameWriter(slaveWrite2)
		if !serveRelayHandshake(t, reader, writer, []string{`cap:in="media:void";double;out="media:void"`}) {
			return
		}
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	sw, err := joinedSwitch([]SocketPair{
		{ID: "test-master-4", Read: engineRead1, Write: engineWrite1},
		{ID: "test-master-5", Read: engineRead2, Write: engineWrite2},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("Failed to create RelaySwitch: %v", err)
	}

	sw.mu.Lock()
	defer sw.mu.Unlock()

	// Verify routing
	idx1, err := sw.findMasterForCap(parsedCap(testCapEcho), nil)
	if err != nil || idx1 != 0 {
		t.Errorf("Expected master 0 for echo, got %d (err=%v)", idx1, err)
	}

	idx2, err := sw.findMasterForCap(parsedCap(`cap:in="media:void";double;out="media:void"`), nil)
	if err != nil || idx2 != 1 {
		t.Errorf("Expected master 1 for double, got %d (err=%v)", idx2, err)
	}

	_, err = sw.findMasterForCap(parsedCap(`cap:in="media:void";unknown;out="media:void"`), nil)
	if err == nil {
		t.Error("Expected error for unknown cap")
	}

	// Verify aggregate capabilities. The wire payload carries caps inside
	// `installed_cartridges[*].cap_groups[*].caps` rather than a flat
	// top-level `caps` array — count the union across both masters.
	var payload map[string]interface{}
	if err := json.Unmarshal(sw.capabilities, &payload); err != nil {
		t.Fatalf("failed to parse aggregate capabilities JSON: %v", err)
	}
	installedCartridges, ok := payload["installed_cartridges"].([]interface{})
	if !ok {
		t.Fatalf("expected installed_cartridges array in aggregate capabilities, got %T", payload["installed_cartridges"])
	}
	totalCaps := 0
	for _, c := range installedCartridges {
		cart, _ := c.(map[string]interface{})
		groups, _ := cart["cap_groups"].([]interface{})
		for _, g := range groups {
			grp, _ := g.(map[string]interface{})
			capsInGroup, _ := grp["caps"].([]interface{})
			totalCaps += len(capsInGroup)
		}
	}
	if totalCaps != 2 {
		t.Errorf("Expected 2 capabilities total across installed cartridges, got %d", totalCaps)
	}
}

// TEST430: Tie-breaking (same cap on multiple masters - first match wins, routing is consistent)
func Test430_relay_switch_tie_breaking(t *testing.T) {
	engineRead1, slaveWrite1 := net.Pipe()
	slaveRead1, engineWrite1 := net.Pipe()
	engineRead2, slaveWrite2 := net.Pipe()
	slaveRead2, engineWrite2 := net.Pipe()

	sameCap := testCapEcho

	// Slave 1 responds with [1]
	go func() {
		reader := NewFrameReader(slaveRead1)
		writer := NewFrameWriter(slaveWrite1)
		if !serveRelayHandshake(t, reader, writer, []string{sameCap}) {
			return
		}

		for {
			frame, err := reader.ReadFrame()
			if err != nil || frame == nil {
				return
			}
			if frame.FrameType == FrameTypeReq {
				response := NewEnd(frame.Id, []byte{1})
				response.RoutingId = frame.RoutingId
				writer.WriteFrame(response)
			}
		}
	}()

	// Slave 2 responds with [2]
	go func() {
		reader := NewFrameReader(slaveRead2)
		writer := NewFrameWriter(slaveWrite2)
		if !serveRelayHandshake(t, reader, writer, []string{sameCap}) {
			return
		}

		for {
			frame, err := reader.ReadFrame()
			if err != nil || frame == nil {
				return
			}
			if frame.FrameType == FrameTypeReq {
				response := NewEnd(frame.Id, []byte{2})
				response.RoutingId = frame.RoutingId
				writer.WriteFrame(response)
			}
		}
	}()

	sw, _ := joinedSwitch([]SocketPair{
		{ID: "test-master-6", Read: engineRead1, Write: engineWrite1},
		{ID: "test-master-7", Read: engineRead2, Write: engineWrite2},
	}, HostPolicy{Network: NetworkPolicyFull})

	// First request
	req1 := NewReq(NewMessageIdFromUint(1), sameCap, []byte{}, "text/plain")
	sw.SendToMaster(req1, nil)
	resp1, _ := sw.ReadFromMasters()
	if len(resp1.Payload) != 1 || resp1.Payload[0] != 1 {
		t.Errorf("First request should route to master 0, got payload %v", resp1.Payload)
	}

	// Second request - should also go to master 0
	req2 := NewReq(NewMessageIdFromUint(2), sameCap, []byte{}, "text/plain")
	sw.SendToMaster(req2, nil)
	resp2, _ := sw.ReadFromMasters()
	if len(resp2.Payload) != 1 || resp2.Payload[0] != 1 {
		t.Errorf("Second request should also route to master 0, got payload %v", resp2.Payload)
	}
}

// TEST431: Continuation frame routing (CHUNK, END follow REQ)
func Test431_relay_switch_continuation_frame_routing(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)

		if !serveRelayHandshake(t, reader, writer, []string{`cap:in="media:void";test;out="media:void"`}) {
			return
		}

		// Read REQ
		req, _ := reader.ReadFrame()
		if req.FrameType != FrameTypeReq {
			t.Errorf("Expected REQ, got %d", req.FrameType)
			return
		}

		// Read CHUNK
		chunk, _ := reader.ReadFrame()
		if chunk.FrameType != FrameTypeChunk {
			t.Errorf("Expected CHUNK, got %d", chunk.FrameType)
			return
		}
		if chunk.Id.ToString() != req.Id.ToString() {
			t.Error("CHUNK ID mismatch")
			return
		}

		// Read END
		end, _ := reader.ReadFrame()
		if end.FrameType != FrameTypeEnd {
			t.Errorf("Expected END, got %d", end.FrameType)
			return
		}
		if end.Id.ToString() != req.Id.ToString() {
			t.Error("END ID mismatch")
			return
		}

		// Send response
		response := NewEnd(req.Id, []byte{42})
		response.RoutingId = req.RoutingId
		writer.WriteFrame(response)
	}()

	sw, _ := joinedSwitch([]SocketPair{{ID: "test-master-8", Read: engineRead, Write: engineWrite}}, HostPolicy{Network: NetworkPolicyFull})

	reqID := NewMessageIdFromUint(1)

	// Send REQ
	req := NewReq(reqID, `cap:in="media:void";test;out="media:void"`, []byte{}, "text/plain")
	sw.SendToMaster(req, nil)

	// Send CHUNK
	payload := []byte{1, 2, 3}
	checksum := ComputeChecksum(payload)
	chunk := NewChunk(reqID, "stream1", 0, payload, 0, checksum)
	sw.SendToMaster(chunk, nil)

	// Send END
	end := NewEnd(reqID, nil)
	sw.SendToMaster(end, nil)

	// Read response
	response, _ := sw.ReadFromMasters()
	if response.FrameType != FrameTypeEnd {
		t.Errorf("Expected END, got %d", response.FrameType)
	}
	if len(response.Payload) != 1 || response.Payload[0] != 42 {
		t.Errorf("Payload mismatch: %v", response.Payload)
	}
}

// TEST432: Empty masters list creates empty switch, add_master works
func Test432_relay_switch_empty_masters_list_error(t *testing.T) {
	_, err := NewRelaySwitch([]SocketPair{}, HostPolicy{Network: NetworkPolicyFull})
	if err == nil {
		t.Fatal("Expected error for empty masters list")
	}
	rsErr, ok := err.(*RelaySwitchError)
	if !ok {
		t.Fatalf("Expected RelaySwitchError, got %T", err)
	}
	if rsErr.Type != RelaySwitchErrorTypeProtocol {
		t.Errorf("Expected Protocol error, got %d", rsErr.Type)
	}
}

// TEST433: Capability aggregation deduplicates caps
func Test433_relay_switch_capability_aggregation_deduplicates(t *testing.T) {
	engineRead1, slaveWrite1 := net.Pipe()
	slaveRead1, engineWrite1 := net.Pipe()
	engineRead2, slaveWrite2 := net.Pipe()
	slaveRead2, engineWrite2 := net.Pipe()

	go func() {
		reader := NewFrameReader(slaveRead1)
		writer := NewFrameWriter(slaveWrite1)
		if !serveRelayHandshake(t, reader, writer, []string{
			testCapEcho,
			`cap:in="media:void";double;out="media:void"`,
		}) {
			return
		}
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	go func() {
		reader := NewFrameReader(slaveRead2)
		writer := NewFrameWriter(slaveWrite2)
		if !serveRelayHandshake(t, reader, writer, []string{
			testCapEcho, // Duplicate
			`cap:in="media:void";triple;out="media:void"`,
		}) {
			return
		}
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	sw, _ := joinedSwitch([]SocketPair{
		{ID: "test-master-9", Read: engineRead1, Write: engineWrite1},
		{ID: "test-master-10", Read: engineRead2, Write: engineWrite2},
	}, HostPolicy{Network: NetworkPolicyFull})

	// The wire payload carries caps inside
	// installed_cartridges[*].cap_groups[*].caps; deduplication is a
	// computed view via RelayNotifyCapabilitiesPayload.CapURNs(), not
	// a property of the payload itself. Both source manifests survive
	// in the aggregate; the dedup is observable through the computed
	// flat view.
	var payload RelayNotifyCapabilitiesPayload
	if err := json.Unmarshal(sw.Capabilities(), &payload); err != nil {
		t.Fatalf("failed to parse aggregate capabilities JSON: %v", err)
	}
	if got := len(payload.InstalledCartridges); got != 2 {
		t.Errorf("Expected 2 installed cartridges in the aggregate (one per master), got %d", got)
	}
	uniqueCaps := payload.CapURNs()
	if len(uniqueCaps) != 3 {
		t.Errorf("Expected 3 unique caps after dedup, got %d: %v", len(uniqueCaps), uniqueCaps)
	}
}

// TEST434: Limits negotiation takes minimum
func Test434_relay_switch_limits_negotiation_minimum(t *testing.T) {
	engineRead1, slaveWrite1 := net.Pipe()
	slaveRead1, engineWrite1 := net.Pipe()
	engineRead2, slaveWrite2 := net.Pipe()
	slaveRead2, engineWrite2 := net.Pipe()

	go func() {
		reader := NewFrameReader(slaveRead1)
		writer := NewFrameWriter(slaveWrite1)
		limits1 := Limits{
			MaxFrame:         1_000_000,
			MaxChunk:         100_000,
			MaxReorderBuffer: DefaultMaxReorderBuffer,
			InitialCredit:    DefaultInitialCredit,
		}
		if !serveRelayHandshakeWithLimits(t, reader, writer, testManifestWithCaps(nil), limits1) {
			return
		}
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	go func() {
		reader := NewFrameReader(slaveRead2)
		writer := NewFrameWriter(slaveWrite2)
		limits2 := Limits{
			MaxFrame:         2_000_000,
			MaxChunk:         50_000,
			MaxReorderBuffer: DefaultMaxReorderBuffer,
			InitialCredit:    DefaultInitialCredit,
		}
		if !serveRelayHandshakeWithLimits(t, reader, writer, testManifestWithCaps(nil), limits2) {
			return
		}
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	sw, err := joinedSwitch([]SocketPair{
		{ID: "test-master-11", Read: engineRead1, Write: engineWrite1},
		{ID: "test-master-12", Read: engineRead2, Write: engineWrite2},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("failed to construct relay switch: %v", err)
	}

	limits := sw.Limits()
	if limits.MaxFrame != 1_000_000 {
		t.Errorf("Expected max_frame 1000000, got %d", limits.MaxFrame)
	}
	if limits.MaxChunk != 50_000 {
		t.Errorf("Expected max_chunk 50000, got %d", limits.MaxChunk)
	}
}

// TEST435: URN matching (exact vs accepts())
func Test435_relay_switch_urn_matching(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	registeredCap := `cap:in="media:text;utf8";process;out="media:text;utf8"`

	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		if !serveRelayHandshake(t, reader, writer, []string{registeredCap}) {
			return
		}

		for {
			frame, err := reader.ReadFrame()
			if err != nil || frame == nil {
				return
			}
			if frame.FrameType == FrameTypeReq {
				response := NewEnd(frame.Id, []byte{42})
				response.RoutingId = frame.RoutingId
				writer.WriteFrame(response)
			}
		}
	}()

	sw, _ := joinedSwitch([]SocketPair{{ID: "test-master-13", Read: engineRead, Write: engineWrite}}, HostPolicy{Network: NetworkPolicyFull})

	// Exact match should work
	req1 := NewReq(NewMessageIdFromUint(1), registeredCap, []byte{}, "text/plain")
	if err := sw.SendToMaster(req1, nil); err != nil {
		t.Errorf("Exact match should work: %v", err)
	}
	resp1, _ := sw.ReadFromMasters()
	if len(resp1.Payload) != 1 || resp1.Payload[0] != 42 {
		t.Errorf("Payload mismatch: %v", resp1.Payload)
	}

	// More specific request SHOULD match under is_dispatchable semantics:
	// Input (contravariant): request's media:text;utf8;normalized conforms_to candidate's media:text;utf8
	// Output (covariant): candidate's media:text;utf8 conforms_to request's media:text
	req2 := NewReq(
		NewMessageIdFromUint(2),
		`cap:in="media:text;utf8;normalized";process;out="media:text"`,
		[]byte{},
		"text/plain",
	)
	if err := sw.SendToMaster(req2, nil); err != nil {
		t.Errorf("More specific request should match under is_dispatchable: %v", err)
	}
	resp2, err := sw.ReadFromMasters()
	if err != nil {
		t.Fatalf("Failed to read response for req2: %v", err)
	}
	if len(resp2.Payload) != 1 || resp2.Payload[0] != 42 {
		t.Errorf("Payload mismatch for req2: %v", resp2.Payload)
	}
}

// TEST437: find_master_for_cap with preferred_cap routes to generic handler With is_dispatchable semantics: - Generic candidate (in=media:) CAN dispatch specific request (in="media:document;ext=pdf") because media: (wildcard) accepts any input type - Preference routes to preferred among dispatchable candidates
func Test437_preferred_cap_routes_to_generic(t *testing.T) {
	// Master 0: generic thumbnail handler
	engineRead0, slaveWrite0 := net.Pipe()
	slaveRead0, engineWrite0 := net.Pipe()

	// Master 1: specific PDF thumbnail handler
	engineRead1, slaveWrite1 := net.Pipe()
	slaveRead1, engineWrite1 := net.Pipe()

	genericCap := `cap:in=media:;generate-thumbnail;out="media:ext=png;image;thumbnail"`
	specificCap := `cap:in="media:document;ext=pdf";generate-thumbnail;out="media:ext=png;image;thumbnail"`

	spawnSlave := func(r, w net.Conn, caps []string) {
		go func() {
			reader := NewFrameReader(r)
			writer := NewFrameWriter(w)
			if !serveRelayHandshake(t, reader, writer, caps) {
				return
			}
			for {
				if _, err := reader.ReadFrame(); err != nil {
					return
				}
			}
		}()
	}
	// Master 0 has identity + generic cap
	spawnSlave(slaveRead0, slaveWrite0, []string{testCapIdentity, genericCap})
	// Master 1 has identity + specific cap
	spawnSlave(slaveRead1, slaveWrite1, []string{testCapIdentity, specificCap})

	sw, err := joinedSwitch([]SocketPair{
		{ID: "test-master-14", Read: engineRead0, Write: engineWrite0},
		{ID: "test-master-15", Read: engineRead1, Write: engineWrite1},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("Failed to create RelaySwitch: %v", err)
	}

	request := `cap:in="media:document;ext=pdf";generate-thumbnail;out="media:ext=png;image;thumbnail"`

	sw.mu.Lock()
	defer sw.mu.Unlock()

	// Without preference: routes to master 1 (specific, closest-specificity wins)
	idx, err := sw.findMasterForCap(parsedCap(request), nil)
	if err != nil || idx != 1 {
		t.Errorf("Without preference: expected master 1 (specific), got %d (err=%v)", idx, err)
	}

	// With preference for generic cap: routes to master 0 (generic is IsEquivalent to preference)
	idx, err = sw.findMasterForCap(parsedCap(request), parsedCap(genericCap))
	if err != nil || idx != 0 {
		t.Errorf("With generic preference: expected master 0, got %d (err=%v)", idx, err)
	}

	// With preference for specific cap: routes to master 1 (specificCap on master 1 is IsEquivalent)
	idx, err = sw.findMasterForCap(parsedCap(request), parsedCap(specificCap))
	if err != nil || idx != 1 {
		t.Errorf("With specific preference: expected master 1, got %d (err=%v)", idx, err)
	}
}

// TEST7431: the router chooses by the proved rule, on parsed caps: of two masters whose caps tie, the first registered, every time; a request whose cap is no cap URN, and one whose preferred cap is none, is a malformed request, never one nothing serves; and a master that advertises a cap that is no cap URN is routed to no more, marked unhealthy, its error naming the cap.
func Test7431_the_router_routes_parsed_caps_by_the_proved_choice(t *testing.T) {
	shared := `cap:in="media:void";shared;out="media:void"`
	engineRead0, slaveWrite0 := net.Pipe()
	slaveRead0, engineWrite0 := net.Pipe()
	engineRead1, slaveWrite1 := net.Pipe()
	slaveRead1, engineWrite1 := net.Pipe()
	spawnSlave := func(r, w net.Conn) {
		go func() {
			reader := NewFrameReader(r)
			writer := NewFrameWriter(w)
			if !serveRelayHandshake(t, reader, writer, []string{testCapIdentity, shared}) {
				return
			}
			for {
				if _, err := reader.ReadFrame(); err != nil {
					return
				}
			}
		}()
	}
	spawnSlave(slaveRead0, slaveWrite0)
	spawnSlave(slaveRead1, slaveWrite1)
	sw, err := joinedSwitch([]SocketPair{
		{ID: "test-master-7431-a", Read: engineRead0, Write: engineWrite0},
		{ID: "test-master-7431-b", Read: engineRead1, Write: engineWrite1},
	}, HostPolicy{Network: NetworkPolicyFull})
	require.NoError(t, err)

	sw.mu.Lock()
	for i := 0; i < 16; i++ {
		idx, err := sw.findMasterForCap(parsedCap(shared), nil)
		require.NoError(t, err)
		assert.Equal(t, 0, idx, "of caps that tie, the first registered is chosen, every time")
	}
	sw.mu.Unlock()

	_, err = sw.AdmissionCapacityForCap("not-a-cap")
	var switchErr *RelaySwitchError
	require.ErrorAs(t, err, &switchErr)
	assert.Equal(t, RelaySwitchErrorTypeInvalidRequest, switchErr.Type)
	assert.True(t, strings.HasPrefix(switchErr.Message, "'not-a-cap' is no cap URN: "), switchErr.Message)

	notACap := "not-a-cap"
	err = sw.SendToMaster(NewReq(NewMessageIdRandom(), shared, nil, "application/cbor"), &notACap)
	require.ErrorAs(t, err, &switchErr)
	assert.Equal(t, RelaySwitchErrorTypeInvalidRequest, switchErr.Type)
	assert.True(t, strings.HasPrefix(switchErr.Message, "the preferred cap 'not-a-cap' is no cap URN: "), switchErr.Message)

	// A cartridge whose cap group advertises a cap that is no cap URN.
	manifest := testManifestWithCaps([]string{testCapIdentity, shared})
	group := manifest["installed_cartridges"].([]interface{})[0].(map[string]interface{})["cap_groups"].([]interface{})[0].(map[string]interface{})
	group["caps"] = append(group["caps"].([]map[string]interface{}), map[string]interface{}{
		"urn": "not-a-cap", "title": "test", "aliases": []interface{}{"test"}, "args": []interface{}{},
	})
	malformed, _ := json.Marshal(manifest)
	limits := DefaultLimits()
	sw.mu.Lock()
	defer sw.mu.Unlock()
	_, err = sw.handleMasterFrame(0, NewRelayNotify(malformed, limits.MaxFrame, limits.MaxChunk, limits.MaxReorderBuffer, limits.InitialCredit))
	require.Error(t, err, "a RelayNotify naming a cap that is no cap URN is refused")
	assert.Contains(t, err.Error(), "advertises 'not-a-cap', which is no cap URN")
	assert.False(t, sw.masters[0].ready(), "the master is unhealthy")
	assert.Contains(t, sw.masters[0].waitingReason(), "'not-a-cap'", "its error names the cap")
	idx, err := sw.findMasterForCap(parsedCap(shared), nil)
	require.NoError(t, err)
	assert.Equal(t, 1, idx, "the malformed master is routed to no more")
}

// TEST438: find_master_for_cap with preference falls back to closest-specificity when preferred cap is not in the comparable set
func Test438_preferred_cap_falls_back_when_not_comparable(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	registered := `cap:in="media:document;ext=pdf";generate-thumbnail;out="media:ext=png;image;thumbnail"`

	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		if !serveRelayHandshake(t, reader, writer, []string{testCapIdentity, registered}) {
			return
		}
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	sw, err := joinedSwitch([]SocketPair{{ID: "test-master-16", Read: engineRead, Write: engineWrite}}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("Failed to create RelaySwitch: %v", err)
	}

	request := `cap:in="media:document;ext=pdf";generate-thumbnail;out="media:ext=png;image;thumbnail"`
	// Preference for an unrelated cap — no equivalent match, falls back to closest-specificity
	unrelated := `cap:in="media:txt;enc=utf8";generate-thumbnail;out="media:ext=png;image;thumbnail"`

	sw.mu.Lock()
	defer sw.mu.Unlock()

	idx, err := sw.findMasterForCap(parsedCap(request), parsedCap(unrelated))
	if err != nil || idx != 0 {
		t.Errorf("Expected fallback to master 0 for unrelated preference, got %d (err=%v)", idx, err)
	}
}

// TEST439: Generic candidate CAN dispatch specific request (but only matches if no more specific candidate exists) With is_dispatchable: generic candidate (in=media:) CAN handle specific request (in="media:document;ext=pdf") because media: accepts any input type. With preference, can route to generic even when more specific exists.
func Test439_generic_candidate_can_dispatch_specific_request(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	genericCap := `cap:in=media:;generate-thumbnail;out="media:ext=png;image;thumbnail"`

	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		if !serveRelayHandshake(t, reader, writer, []string{testCapIdentity, genericCap}) {
			return
		}
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	sw, err := joinedSwitch([]SocketPair{{ID: "test-master-17", Read: engineRead, Write: engineWrite}}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("Failed to create RelaySwitch: %v", err)
	}

	// Specific PDF request — generic handler CAN dispatch it
	request := `cap:in="media:document;ext=pdf";generate-thumbnail;out="media:ext=png;image;thumbnail"`

	sw.mu.Lock()
	defer sw.mu.Unlock()

	idx, err := sw.findMasterForCap(parsedCap(request), nil)
	if err != nil || idx != 0 {
		t.Errorf("Generic candidate should dispatch specific request: got %d (err=%v)", idx, err)
	}
}

// =============================================================
// Wire-format tests for CartridgeAttachmentErrorKind
// =============================================================
//
// The kind enum crosses three boundaries (relay socket JSON, gRPC
// proto enum, and on the Mac side NSXPC dictionaries). Every
// variant's string value MUST match its proto snake_case name
// byte-for-byte; otherwise a Swift-side cartridge marked
// `disabled` arrives at the engine as an unknown variant and the
// whole RelayNotify aggregate fails to deserialize for that
// master.
//
// Test1720/1721/1722 mirror the Rust counterparts in
// capdag/src/bifaci/relay_switch.rs. Cross-language parity is the
// whole point — these are not "test the language's enum" tests,
// they're "test that the Go port hasn't drifted from the wire
// contract" tests.

// Test6374_CartridgeAttachmentErrorKindMatchesProtoSnakeCase pins
// every variant's string value against its proto snake_case
// name. New variants must be added here AND in the Rust /
// Swift / proto sides.
func Test6374_CartridgeAttachmentErrorKindMatchesProtoSnakeCase(t *testing.T) {
	cases := []struct {
		kind     CartridgeAttachmentErrorKind
		expected string
	}{
		{CartridgeAttachmentErrorKindIncompatible, "incompatible"},
		{CartridgeAttachmentErrorKindManifestInvalid, "manifest_invalid"},
		{CartridgeAttachmentErrorKindHandshakeFailed, "handshake_failed"},
		{CartridgeAttachmentErrorKindIdentityRejected, "identity_rejected"},
		{CartridgeAttachmentErrorKindEntryPointMissing, "entry_point_missing"},
		{CartridgeAttachmentErrorKindQuarantined, "quarantined"},
		{CartridgeAttachmentErrorKindMisplaced, "misplaced"},
		{CartridgeAttachmentErrorKindNotListed, "not_listed"},
		{CartridgeAttachmentErrorKindDisabled, "disabled"},
		{CartridgeAttachmentErrorKindRegistryUnverified, "registry_unverified"},
	}
	for _, c := range cases {
		if string(c.kind) != c.expected {
			t.Errorf("variant %q must have string value %q to match cartridge.proto's CartridgeAttachmentErrorKind",
				c.kind, c.expected)
		}
	}
}

// Test6379_CartridgeAttachmentErrorJSONRoundTrips verifies a
// CartridgeAttachmentError marshals to JSON and unmarshals back
// without changing the kind for every variant. RelayNotify wire
// payload is JSON; a single-variant regression breaks the entire
// per-master parse.
func Test6379_CartridgeAttachmentErrorJSONRoundTrips(t *testing.T) {
	cases := []CartridgeAttachmentErrorKind{
		CartridgeAttachmentErrorKindIncompatible,
		CartridgeAttachmentErrorKindManifestInvalid,
		CartridgeAttachmentErrorKindHandshakeFailed,
		CartridgeAttachmentErrorKindIdentityRejected,
		CartridgeAttachmentErrorKindEntryPointMissing,
		CartridgeAttachmentErrorKindQuarantined,
		CartridgeAttachmentErrorKindMisplaced,
		CartridgeAttachmentErrorKindNotListed,
		CartridgeAttachmentErrorKindDisabled,
		CartridgeAttachmentErrorKindRegistryUnverified,
	}
	for _, kind := range cases {
		original := CartridgeAttachmentError{
			Kind:                  kind,
			Message:               "round-trip test for " + string(kind),
			DetectedAtUnixSeconds: 1700000000,
		}
		data, err := json.Marshal(original)
		if err != nil {
			t.Fatalf("marshal failed for kind %q: %v", kind, err)
		}
		var decoded CartridgeAttachmentError
		if err := json.Unmarshal(data, &decoded); err != nil {
			t.Fatalf("unmarshal failed for kind %q (json=%s): %v", kind, data, err)
		}
		if decoded.Kind != original.Kind {
			t.Errorf("kind round-trip drift: original=%q decoded=%q (json=%s)",
				original.Kind, decoded.Kind, data)
		}
		if decoded.Message != original.Message {
			t.Errorf("message round-trip drift for kind %q: original=%q decoded=%q",
				kind, original.Message, decoded.Message)
		}
		if decoded.DetectedAtUnixSeconds != original.DetectedAtUnixSeconds {
			t.Errorf("detected_at_unix_seconds round-trip drift for kind %q: original=%d decoded=%d",
				kind, original.DetectedAtUnixSeconds, decoded.DetectedAtUnixSeconds)
		}
	}
}

// Test6423_CartridgeAttachmentErrorDecodesProtoSnakeCaseStrings is the
// engine→Go-host (or Swift→Go-host) decode path: incoming JSON
// uses the snake_case wire format, and the Go side must resolve
// each string into the matching variant. CartridgeAttachmentErrorKind
// is just `type ... string`, so this test is also a check that the
// JSON unmarshaller doesn't normalise/lowercase/etc the bytes
// behind our backs.
func Test6423_CartridgeAttachmentErrorDecodesProtoSnakeCaseStrings(t *testing.T) {
	cases := []struct {
		raw          string
		expectedKind CartridgeAttachmentErrorKind
	}{
		{"incompatible", CartridgeAttachmentErrorKindIncompatible},
		{"manifest_invalid", CartridgeAttachmentErrorKindManifestInvalid},
		{"handshake_failed", CartridgeAttachmentErrorKindHandshakeFailed},
		{"identity_rejected", CartridgeAttachmentErrorKindIdentityRejected},
		{"entry_point_missing", CartridgeAttachmentErrorKindEntryPointMissing},
		{"quarantined", CartridgeAttachmentErrorKindQuarantined},
		{"misplaced", CartridgeAttachmentErrorKindMisplaced},
		{"not_listed", CartridgeAttachmentErrorKindNotListed},
		{"disabled", CartridgeAttachmentErrorKindDisabled},
		{"registry_unverified", CartridgeAttachmentErrorKindRegistryUnverified},
	}
	for _, c := range cases {
		jsonStr := `{"kind":"` + c.raw + `","message":"x","detected_at_unix_seconds":1}`
		var decoded CartridgeAttachmentError
		if err := json.Unmarshal([]byte(jsonStr), &decoded); err != nil {
			t.Fatalf("unmarshal of %s failed: %v", jsonStr, err)
		}
		if decoded.Kind != c.expectedKind {
			t.Errorf("wire kind %q must decode to %q, got %q",
				c.raw, c.expectedKind, decoded.Kind)
		}
	}
}

// ============================================================
// Reattach-by-id tests for the cardinality-stable slot model.
//
// When a master dies and the host reconnects, the new socket MUST
// attach to the same slot index — preserving routing entries
// keyed by index. Accumulating zombie slots on each reconnect was
// the bug class these tests guard against.

func Test133_ReattachByIDPreservesSlotIndex(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	// Slave 1: send RelayNotify, answer the identity probe, and stay
	// alive until the pipe closes.
	go func() {
		writer := NewFrameWriter(slaveWrite)
		reader := NewFrameReader(slaveRead)
		if !serveRelayHandshake(t, reader, writer, []string{testCapIdentity}) {
			return
		}
		// Block on a read so the pipe stays open until the test
		// closes its end.
		_, _ = reader.ReadFrame()
	}()

	sw, err := joinedSwitch([]SocketPair{
		{ID: "xpc-service", Read: engineRead, Write: engineWrite},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("NewRelaySwitch: %v", err)
	}
	if got := len(sw.masters); got != 1 {
		t.Fatalf("masters len: got %d, want 1", got)
	}
	if sw.masters[0].id != "xpc-service" {
		t.Fatalf("master id: got %q, want %q", sw.masters[0].id, "xpc-service")
	}
	if !sw.masters[0].ready() {
		t.Fatalf("master should be healthy after construction")
	}

	// Simulate master death via the same code path the frame loop
	// uses on EOF. Bypassing the frame loop keeps the test focused
	// on the reattach contract itself.
	sw.handleMasterDeath(0)
	if got := len(sw.masters); got != 1 {
		t.Fatalf("handleMasterDeath must NOT remove the slot — reattach depends on it staying in place; got len %d", got)
	}
	if sw.masters[0].ready() {
		t.Fatalf("master should be unhealthy after handleMasterDeath")
	}

	// Reconnect: build a fresh slave + pipe pair under the SAME id.
	engineRead2, slaveWrite2 := net.Pipe()
	slaveRead2, engineWrite2 := net.Pipe()

	go func() {
		writer := NewFrameWriter(slaveWrite2)
		reader := NewFrameReader(slaveRead2)
		// AddMaster now runs an end-to-end identity probe whenever the
		// reattaching host advertises caps (mirrors Rust add_master), so
		// the slave must answer it before the slot can come back healthy.
		if !serveRelayHandshake(t, reader, writer, []string{testCapIdentity}) {
			return
		}
		_, _ = reader.ReadFrame()
	}()

	newIdx, err := joinHost(sw, SocketPair{
		ID:    "xpc-service",
		Read:  engineRead2,
		Write: engineWrite2,
	})
	if err != nil {
		t.Fatalf("AddMaster reattach: %v", err)
	}
	if newIdx != 0 {
		t.Fatalf("reattach MUST return the same slot index (0), not append a new slot; got %d", newIdx)
	}
	if got := len(sw.masters); got != 1 {
		t.Fatalf("reattach MUST NOT grow the slot count — that was the zombie-slot bug; got len %d", got)
	}
	if !sw.masters[0].ready() {
		t.Fatalf("slot should be healthy after reattach")
	}
	if sw.masters[0].id != "xpc-service" {
		t.Fatalf("slot id MUST be preserved across reattach; got %q", sw.masters[0].id)
	}
}

// TEST134: Add master with duplicate healthy i d errors
func Test134_AddMasterWithDuplicateHealthyIDErrors(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	go func() {
		writer := NewFrameWriter(slaveWrite)
		reader := NewFrameReader(slaveRead)
		if !serveRelayHandshake(t, reader, writer, []string{testCapIdentity}) {
			return
		}
		_, _ = reader.ReadFrame()
	}()

	sw, err := joinedSwitch([]SocketPair{
		{ID: "xpc-service", Read: engineRead, Write: engineWrite},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("NewRelaySwitch: %v", err)
	}
	if !sw.masters[0].ready() {
		t.Fatalf("slot should be healthy after construction")
	}

	// Try to add a second master with the same id while healthy.
	// The duplicate-id check fires BEFORE any I/O on the dummy
	// pipes, so the dummies never have to go through a handshake.
	dummyRead, _ := net.Pipe()
	dummyOther, _ := net.Pipe()
	_, err = joinHost(sw, SocketPair{
		ID:    "xpc-service",
		Read:  dummyRead,
		Write: dummyOther,
	})
	if err == nil {
		t.Fatalf("re-adding a healthy id must error")
	}
	if !strings.Contains(err.Error(), "already attached to a ready slot") {
		t.Fatalf("error message should name the cardinality violation; got %q", err.Error())
	}
	if got := len(sw.masters); got != 1 {
		t.Fatalf("no slot should be created when the duplicate-id check fires; got len %d", got)
	}
}

// TEST1965: attachment is decided by the SOCKET, not the health flag. A
// slot whose identity probe is pending is unhealthy yet attached — its
// socket is open — and reattaching over it would strand the host;
// SlotAcceptsAttach says no and AddMaster refuses, so a host that asks
// first never dials a slot it holds. Once the slave drops its socket
// (reader EOF → the slot detaches) the same id reattaches in place.
func Test1965_AttachDecidedBySocketLivenessNotHealth(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()
	release := make(chan struct{})

	go func() {
		writer := NewFrameWriter(slaveWrite)
		reader := NewFrameReader(slaveRead)
		if !serveRelayHandshake(t, reader, writer, []string{testCapIdentity}) {
			return
		}
		<-release
		_ = slaveWrite.Close()
		_ = slaveRead.Close()
	}()

	sw, err := joinedSwitch([]SocketPair{
		{ID: "xpc-service", Read: engineRead, Write: engineWrite},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("NewRelaySwitch: %v", err)
	}
	if sw.SlotAcceptsAttach("xpc-service") {
		t.Fatalf("a healthy attached slot must not accept a second attach")
	}
	if !sw.SlotAcceptsAttach("never-seen") {
		t.Fatalf("an id with no slot is always attachable")
	}

	// Unhealthy but attached (the identity-probe-pending state): the
	// health flag alone must not open the slot.
	sw.mu.Lock()
	sw.masters[0].host.view.Heard = false
	sw.mu.Unlock()
	if sw.SlotAcceptsAttach("xpc-service") {
		t.Fatalf("an unhealthy slot whose socket is still open is still attached")
	}
	dummyRead, _ := net.Pipe()
	dummyOther, _ := net.Pipe()
	_, err = joinHost(sw, SocketPair{ID: "xpc-service", Read: dummyRead, Write: dummyOther})
	if err == nil {
		t.Fatalf("attaching over an open socket must be refused")
	}
	if !strings.Contains(err.Error(), "connected but not ready") {
		t.Fatalf("the refusal names the real state; got %q", err.Error())
	}
	sw.mu.Lock()
	sw.masters[0].host.view.Heard = true
	sw.mu.Unlock()

	// The slave drops its socket: the reader exits, the slot detaches —
	// without the pump having to run (the reader itself marks it).
	close(release)
	deadline := time.Now().Add(5 * time.Second)
	for !sw.SlotAcceptsAttach("xpc-service") {
		if time.Now().After(deadline) {
			t.Fatalf("the slot must detach once its socket is gone")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Reattach in place.
	engineRead2, slaveWrite2 := net.Pipe()
	slaveRead2, engineWrite2 := net.Pipe()
	go func() {
		writer := NewFrameWriter(slaveWrite2)
		reader := NewFrameReader(slaveRead2)
		if !serveRelayHandshake(t, reader, writer, []string{testCapIdentity}) {
			return
		}
		_, _ = reader.ReadFrame()
	}()
	idx, err := joinHost(sw, SocketPair{ID: "xpc-service", Read: engineRead2, Write: engineWrite2})
	if err != nil {
		t.Fatalf("a detached slot reattaches: %v", err)
	}
	if idx != 0 || len(sw.masters) != 1 {
		t.Fatalf("reattach must reuse slot 0; got idx %d, len %d", idx, len(sw.masters))
	}
	if sw.SlotAcceptsAttach("xpc-service") {
		t.Fatalf("a reattached slot is attached again")
	}
}

// TEST6745: RelaySwitch::new rejects duplicate ids in its cardinality list.
func Test6745_RelaySwitchNewRejectsDuplicateIDs(t *testing.T) {
	a, _ := net.Pipe()
	aOther, _ := net.Pipe()
	b, _ := net.Pipe()
	bOther, _ := net.Pipe()

	_, err := NewRelaySwitch([]SocketPair{
		{ID: "dup-id", Read: a, Write: aOther},
		{ID: "dup-id", Read: b, Write: bOther},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err == nil {
		t.Fatalf("duplicate ids must be rejected")
	}
	if !strings.Contains(err.Error(), `duplicate master id "dup-id"`) {
		t.Fatalf("error should name the duplicate id; got %q", err.Error())
	}
}

// TEST487: RelaySwitch construction verifies identity through relay chain
func Test487_relay_switch_identity_verification_succeeds(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		// Advertise identity + one test cap so construction runs the
		// end-to-end identity probe before the caps become routable.
		if !serveRelayHandshake(t, reader, writer, []string{
			testCapIdentity,
			`cap:in="media:void";test;out="media:void"`,
		}) {
			return
		}
		// Keep the pipe open after the probe.
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	sw, err := joinedSwitch([]SocketPair{
		{ID: "test-master-0", Read: engineRead, Write: engineWrite},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("construction must succeed when identity verification passes: %v", err)
	}

	sw.mu.Lock()
	defer sw.mu.Unlock()

	// Construction succeeded — caps are populated and routable.
	idx, err := sw.findMasterForCap(parsedCap(testCapIdentity), nil)
	if err != nil || idx != 0 {
		t.Errorf("expected master 0 for identity cap, got %d (err=%v)", idx, err)
	}
	idx, err = sw.findMasterForCap(parsedCap(`cap:in="media:void";test;out="media:void"`), nil)
	if err != nil || idx != 0 {
		t.Errorf("expected master 0 for test cap, got %d (err=%v)", idx, err)
	}
}

// TEST488: a host that gives no answer but a broken cartridge's own error joins
// and is not ready: nothing of it is routed, and its record stands as the host
// gave it.
func Test488_relay_switch_identity_verification_fails(t *testing.T) {
	host := hostOf(t, "test-master-0", []string{"broken"}, map[string]string{"broken": "BROKEN"}, true)
	sw, err := NewRelaySwitch([]SocketPair{host.pair}, HostPolicy{Network: NetworkPolicyFull})
	require.NoError(t, err, "a host joins whatever its cartridges answer")
	require.Eventually(t, func() bool {
		ready, why := hostReadyAndWhy(sw, 0)
		return !ready && strings.Contains(why, "[BROKEN] broken is broken")
	}, 5*time.Second, time.Millisecond)
	assert.Nil(t, recordOf(t, sw, "broken").AttachmentError)
	assert.False(t, servesOwnCap(sw, "broken"), "its cap is not routed")
}

// buildSwitchWithNCaplessMasters builds a switch whose masters connect
// but RelayNotify an EMPTY cap set — mirrors the real-world "cartridges
// still inspecting / verifying" state where the master has connected
// but no cartridge has reached Operational yet. Its one cartridge is
// attached, so each master still answers the identity probe. Mirrors Rust's
// build_switch_with_n_capless_masters.
func buildSwitchWithNCaplessMasters(t *testing.T, n int) *RelaySwitch {
	t.Helper()
	sockets := make([]SocketPair, 0, n)
	for i := 0; i < n; i++ {
		engineRead, slaveWrite := net.Pipe()
		slaveRead, engineWrite := net.Pipe()
		go func() {
			reader := NewFrameReader(slaveRead)
			writer := NewFrameWriter(slaveWrite)
			if !serveRelayHandshake(t, reader, writer, []string{}) {
				return
			}
			for {
				if _, err := reader.ReadFrame(); err != nil {
					return
				}
			}
		}()
		sockets = append(sockets, SocketPair{
			ID:    fmt.Sprintf("test-master-%d", i),
			Read:  engineRead,
			Write: engineWrite,
		})
	}
	sw, err := joinedSwitch(sockets, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("buildSwitchWithNCaplessMasters(%d): %v", n, err)
	}
	return sw
}

// constHandler returns a constant byte string (ignores input).
// Mirrors the Rust ConstHandler used by the add_master / preferred-cap
// routing tests.
type constHandler struct {
	value string
}

func (h constHandler) HandleRequest(_ string, input <-chan Frame, output *ResponseWriter, _ PeerInvoker, _ NetworkAccess) {
	// Drain input until END.
	for frame := range input {
		if frame.FrameType == FrameTypeEnd {
			break
		}
	}
	output.EmitResponse(nil, []byte(h.value))
}

// wireInProcessHost connects an InProcessCartridgeHost directly to one
// end of a net.Pipe and returns the switch-side SocketPair. The Go
// InProcessCartridgeHost.Run already sends the RelayNotify, answers the
// identity probe, and routes REQs — so it stands in for Rust's
// host→RelaySlave→switch chain (the RelaySlave is a transparent
// forwarder; omitting it does not change observable switch behavior).
func wireInProcessHost(t *testing.T, id string, host *InProcessCartridgeHost) SocketPair {
	t.Helper()
	// A real socketpair (buffered, full-duplex) rather than net.Pipe:
	// the in-process host batches its handshake writes, which would
	// deadlock against an unbuffered pipe.
	hostConn, switchConn := createSocketPair(t)
	go func() {
		_ = host.Run(hostConn, hostConn)
	}()
	return SocketPair{ID: id, Read: switchConn, Write: switchConn}
}

// readSwitchResponse drains the switch response stream for rid and
// returns the concatenated CBOR-decoded chunk payloads up to END.
func readSwitchResponse(t *testing.T, sw *RelaySwitch, rid MessageId) []byte {
	t.Helper()
	var data []byte
	for i := 0; i < 20; i++ {
		frame, err := sw.ReadFromMasters()
		if err != nil {
			t.Fatalf("ReadFromMasters: %v", err)
		}
		if !frame.Id.Equals(rid) {
			continue
		}
		switch frame.FrameType {
		case FrameTypeChunk:
			decoded, err := DecodeChunkPayload(frame.Payload)
			if err != nil {
				t.Fatalf("DecodeChunkPayload: %v", err)
			}
			data = append(data, decoded...)
		case FrameTypeEnd:
			return data
		case FrameTypeErr:
			t.Fatalf("unexpected ERR: %s", frame.ErrorMessage())
		}
	}
	t.Fatalf("did not receive END for rid %s", rid.ToString())
	return nil
}

// TEST132: add_master dynamically connects new host to running switch
func Test0132_add_master_dynamic(t *testing.T) {
	// Create initial switch with handler A (alpha).
	capA := `cap:in="media:void";alpha;out="media:void"`
	hostA := NewInProcessCartridgeHost(
		InProcessHostIdentityForTest("alpha-host"),
		[]HandlerRegistration{{
			Name:    "alpha",
			Caps:    []cap.Cap{makeTestCap(t, capA)},
			Handler: constHandler{value: "alpha"},
		}},
	)
	spA := wireInProcessHost(t, "test-master-0", hostA)

	sw, err := joinedSwitch([]SocketPair{spA}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("NewRelaySwitch: %v", err)
	}
	if got := len(sw.masters); got != 1 {
		t.Fatalf("masters len: got %d, want 1", got)
	}

	// Add handler B (beta) dynamically. A distinct id exercises the
	// append branch of AddMaster (slot index 1).
	capB := `cap:in="media:void";beta;out="media:void"`
	hostB := NewInProcessCartridgeHost(
		InProcessHostIdentityForTest("beta-host"),
		[]HandlerRegistration{{
			Name:    "beta",
			Caps:    []cap.Cap{makeTestCap(t, capB)},
			Handler: constHandler{value: "beta"},
		}},
	)
	spB := wireInProcessHost(t, "test-master-1", hostB)

	idx, err := joinHost(sw, spB)
	if err != nil {
		t.Fatalf("AddMaster: %v", err)
	}
	if idx != 1 {
		t.Fatalf("AddMaster must append at index 1, got %d", idx)
	}
	if got := len(sw.masters); got != 2 {
		t.Fatalf("masters len: got %d, want 2", got)
	}

	// Verify both caps are in the aggregate capabilities.
	var payload RelayNotifyCapabilitiesPayload
	if err := json.Unmarshal(sw.Capabilities(), &payload); err != nil {
		t.Fatalf("parse aggregate capabilities: %v", err)
	}
	caps := payload.CapURNs()
	foundAlpha, foundBeta := false, false
	for _, c := range caps {
		if strings.Contains(c, "alpha") {
			foundAlpha = true
		}
		if strings.Contains(c, "beta") {
			foundBeta = true
		}
	}
	if !foundAlpha {
		t.Errorf("aggregate caps missing alpha: %v", caps)
	}
	if !foundBeta {
		t.Errorf("aggregate caps missing beta: %v", caps)
	}

	// Execute against beta (dynamically added master).
	rid := NewMessageIdRandom()
	maxChunk := sw.Limits().MaxChunk
	frames := BuildRequestFrames(rid, capB, nil, maxChunk)
	for i := range frames {
		if err := sw.SendToMaster(&frames[i], nil); err != nil {
			t.Fatalf("SendToMaster: %v", err)
		}
	}

	got := readSwitchResponse(t, sw, rid)
	if string(got) != "beta" {
		t.Errorf("expected response %q, got %q", "beta", string(got))
	}
}

// TEST666: Preferred cap routing - routes to exact equivalent when multiple masters match
func Test666_preferred_cap_routing(t *testing.T) {
	// Master 0: exact-match handler (matches request exactly — closest specificity).
	capExact := `cap:in="media:void";test;out="media:void"`
	hostExact := NewInProcessCartridgeHost(
		InProcessHostIdentityForTest("exact-host"),
		[]HandlerRegistration{{
			Name:    "exact",
			Caps:    []cap.Cap{makeTestCap(t, capExact)},
			Handler: constHandler{value: "EXACT"},
		}},
	)

	// Master 1: more-specific handler (extra tag — also matches, but
	// further from the request).
	capExtra := `cap:in="media:void";test;ext=pdf;out="media:void"`
	hostExtra := NewInProcessCartridgeHost(
		InProcessHostIdentityForTest("extra-host"),
		[]HandlerRegistration{{
			Name:    "extra",
			Caps:    []cap.Cap{makeTestCap(t, capExtra)},
			Handler: constHandler{value: "EXTRA"},
		}},
	)

	spExact := wireInProcessHost(t, "test-master-0", hostExact)
	spExtra := wireInProcessHost(t, "test-master-1", hostExtra)

	sw, err := joinedSwitch([]SocketPair{spExact, spExtra}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("NewRelaySwitch: %v", err)
	}
	if got := len(sw.masters); got != 2 {
		t.Fatalf("masters len: got %d, want 2", got)
	}

	reqCap := `cap:in="media:void";test;out="media:void"`

	// Test 1: without preferred_cap, routes to exact match (closest specificity).
	rid1 := NewMessageIdFromUint(1)
	maxChunk := sw.Limits().MaxChunk
	frames1 := BuildRequestFrames(rid1, reqCap, nil, maxChunk)
	for i := range frames1 {
		if err := sw.SendToMaster(&frames1[i], nil); err != nil {
			t.Fatalf("SendToMaster (no preference): %v", err)
		}
	}
	resp1 := readSwitchResponse(t, sw, rid1)
	if string(resp1) != "EXACT" {
		t.Errorf("Without preferred_cap, should route to exact-match handler (closest specificity); got %q", string(resp1))
	}

	// Test 2: with preferred_cap = capExtra, routes to extra handler (preferred override).
	rid2 := NewMessageIdFromUint(2)
	frames2 := BuildRequestFrames(rid2, reqCap, nil, maxChunk)
	pref := capExtra
	for i := range frames2 {
		var p *string
		if frames2[i].FrameType == FrameTypeReq {
			p = &pref
		}
		if err := sw.SendToMaster(&frames2[i], p); err != nil {
			t.Fatalf("SendToMaster (with preference): %v", err)
		}
	}
	resp2 := readSwitchResponse(t, sw, rid2)
	if string(resp2) != "EXTRA" {
		t.Errorf("With preferred_cap, should route to extra handler (preferred override); got %q", string(resp2))
	}
}

// =========================================================================
// Deferred runtime identity probe / health-filtered routing / cap watch
// =========================================================================

// deferredIdentityNotify builds a populated RelayNotify manifest carrying
// capURNs under a single installed cartridge whose id is a FIXED
// "test-cartridge" (so inventory assertions can find it by id). Mirrors
// the populated notify in Rust's slave_deferred_identity helper.
func deferredIdentityNotify(capURNs []string) []byte {
	groupCaps := make([]map[string]interface{}, 0, len(capURNs))
	for _, u := range capURNs {
		groupCaps = append(groupCaps, map[string]interface{}{
			"urn":     u,
			"title":   "test",
			"aliases": []interface{}{"test"},
			"args":    []interface{}{},
		})
	}
	manifest := map[string]interface{}{
		"discovered": true, "installed_cartridges": []interface{}{
			map[string]interface{}{
				"registry_url": nil,
				"channel":      "release",
				"id":           "test-cartridge",
				"version":      "0.0.0",
				"sha256":       "0000000000000000000000000000000000000000000000000000000000000000",
				// v4: an advertised installed cartridge always carries its
				// runtime stats — the switch resolves admission capacities
				// from the pool map.
				"runtime_stats": map[string]interface{}{
					"running": true,
					"pools":   testPoolStatesJSON(capURNs),
				},
				"cap_groups": []interface{}{
					map[string]interface{}{
						"name":         "test",
						"caps":         groupCaps,
						"adapter_urns": []interface{}{},
					},
				},
			},
		},
	}
	data, _ := json.Marshal(manifest)
	return data
}

// serveDeferredIdentity is the Go port of Rust's slave_deferred_identity.
// It sends an EMPTY initial RelayNotify (so construction skips the
// synchronous identity probe and the master joins capless+healthy), then
// a populated RelayNotify carrying capURNs (the empty→non-empty transition
// the relay must re-verify), then answers the runtime identity probe: if
// succeed it hostEchoes the probe nonce back verbatim on the probe's flow
// (probe passes → master flips healthy → caps routable); if !succeed it
// replies ERR (probe fails → master stays unhealthy, caps held back).
func serveDeferredIdentity(t *testing.T, reader *FrameReader, writer *FrameWriter, capURNs []string, succeed bool) {
	t.Helper()
	serveDeferredIdentityAfter(t, reader, writer, capURNs, succeed, 0)
}

// serveDeferredIdentityAfter is serveDeferredIdentity whose echo comes
// `starting` after the probe has arrived, as from a host whose cartridge
// takes that long to start.
func serveDeferredIdentityAfter(t *testing.T, reader *FrameReader, writer *FrameWriter, capURNs []string, succeed bool, starting time.Duration) {
	t.Helper()

	// 1. Empty initial RelayNotify — construction skips the probe.
	empty, _ := json.Marshal(map[string]interface{}{"discovered": true, "installed_cartridges": []interface{}{}})
	if err := SendNotify(writer, empty, DefaultLimits()); err != nil {
		t.Errorf("serveDeferredIdentity: empty SendNotify: %v", err)
		return
	}
	if !expectPolicy(t, reader) {
		return
	}

	// 2. Populated RelayNotify — the empty→non-empty transition.
	if err := SendNotify(writer, deferredIdentityNotify(capURNs), DefaultLimits()); err != nil {
		t.Errorf("serveDeferredIdentity: populated SendNotify: %v", err)
		return
	}

	// 3. Answer the runtime identity probe.
	var probeRid *MessageId
	var probeXid *MessageId
	var nonce []byte
	for {
		f, err := reader.ReadFrame()
		if err != nil || f == nil {
			return
		}
		switch f.FrameType {
		case FrameTypeReq:
			rid := f.Id
			probeRid = &rid
			probeXid = f.RoutingId
			if !succeed {
				errFrame := NewErr(f.Id, "BROKEN", AttributionClassInternal, "test cartridge", nil)
				errFrame.RoutingId = f.RoutingId
				_ = writer.WriteFrame(errFrame)
				// A host that has answered stays connected.
				for {
					if rest, err := reader.ReadFrame(); err != nil || rest == nil {
						return
					}
				}
			}
		case FrameTypeChunk:
			nonce = append(nonce, f.Payload...)
		case FrameTypeEnd:
			// Echo the accumulated nonce back verbatim on the probe flow.
			if probeRid == nil {
				return
			}
			time.Sleep(starting)
			rid := *probeRid
			streamID := "identity-echo"
			ss := NewStreamStart(rid, streamID, "media:", nil)
			ss.RoutingId = probeXid
			checksum := ComputeChecksum(nonce)
			chunk := NewChunk(rid, streamID, 0, nonce, 0, checksum)
			chunk.RoutingId = probeXid
			se := NewStreamEnd(rid, streamID, 1)
			se.RoutingId = probeXid
			end := NewEnd(rid, nil)
			end.RoutingId = probeXid
			for _, fr := range []*Frame{ss, chunk, se, end} {
				if err := writer.WriteFrame(fr); err != nil {
					return
				}
			}
			return
		}
	}
}

// hostReadyAndWhy reads whether a host is ready, and if not why, under the
// switch lock.
func hostReadyAndWhy(sw *RelaySwitch, idx int) (bool, string) {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	return sw.masters[idx].ready(), sw.masters[idx].waitingReason()
}

// TEST0131: a host that joins with nothing attached and then attaches a
// cartridge is asked before anything of it is routed; one that gives no answer
// is not ready, and its caps are in no cap table.
func Test0131_runtime_identity_probe_required_on_empty_to_nonempty_transition(t *testing.T) {
	host := hostOf(t, "test-master-0", []string{"late"}, map[string]string{"late": "BROKEN"}, false)
	sw, err := joinedSwitch([]SocketPair{host.pair}, HostPolicy{Network: NetworkPolicyFull})
	require.NoError(t, err)
	host.announce(t, host.rows)
	require.Equal(t, "late", <-host.askedOf)
	require.Eventually(t, func() bool {
		_, why := hostReadyAndWhy(sw, 0)
		return strings.Contains(why, "[BROKEN] late is broken")
	}, 5*time.Second, time.Millisecond)
	assert.False(t, servesOwnCap(sw, "late"))
}

// TEST0135: the runtime identity probe SUCCESS path — a master that
// advertises caps AFTER connecting (empty→non-empty) and then passes the
// probe must flip healthy and its caps must become routable.
func Test0135_runtime_identity_probe_success_makes_caps_routable(t *testing.T) {
	engineRead, slaveWrite := createSocketPair(t)
	slaveRead, engineWrite := createSocketPair(t)

	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		serveDeferredIdentity(t, reader, writer, []string{
			testCapIdentity,
			`cap:in="media:void";test;out="media:void"`,
		}, true) // probe succeeds
	}()

	sw, err := joinedSwitch([]SocketPair{
		{ID: "test-master-0", Read: engineRead, Write: engineWrite},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("construction must succeed for empty-cap initial notify: %v", err)
	}
	sw.StartBackgroundPump()

	// Poll until the probe driver completes the round-trip: the post-init
	// advertised cap becomes routable only AFTER the probe passes.
	deadline := time.Now().Add(15 * time.Second)
	routable := false
	for time.Now().Before(deadline) {
		sw.mu.Lock()
		idx, ferr := sw.findMasterForCap(parsedCap(`cap:in="media:void";test;out="media:void"`), nil)
		sw.mu.Unlock()
		if ferr == nil && idx == 0 {
			routable = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !routable {
		t.Fatalf("after a successful runtime identity probe the master's post-init advertised cap must become routable")
	}
	if ready, why := hostReadyAndWhy(sw, 0); !ready {
		t.Fatalf("a host that answered is ready, not: %s", why)
	}
}

// TEST1715: a runtime identity probe whose answer comes after longer than the
// probe's answer alone is given, as when its host starts the cartridge to
// answer it, passes: the probe waits as long as a host gives a start, and
// the master's caps become routable.
func Test1715_an_identity_probe_waits_for_its_cartridge_to_start(t *testing.T) {
	engineRead, slaveWrite := createSocketPair(t)
	slaveRead, engineWrite := createSocketPair(t)
	const starting = 12 * time.Second

	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		serveDeferredIdentityAfter(t, reader, writer, []string{
			testCapIdentity,
			`cap:in="media:void";test;out="media:void"`,
		}, true, starting)
	}()

	// Joined without waiting for its answer, which this test's host holds back.
	sw, err := NewRelaySwitch([]SocketPair{
		{ID: "test-master-0", Read: engineRead, Write: engineWrite},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("construction must succeed for empty-cap initial notify: %v", err)
	}
	sw.StartBackgroundPump()

	deadline := time.Now().Add(starting + 15*time.Second)
	for time.Now().Before(deadline) {
		sw.mu.Lock()
		idx, ferr := sw.findMasterForCap(parsedCap(`cap:in="media:void";test;out="media:void"`), nil)
		sw.mu.Unlock()
		if ferr == nil && idx == 0 {
			return
		}
		if _, why := hostReadyAndWhy(sw, 0); why != "" && !strings.Contains(why, "has not answered yet") {
			t.Fatalf("the question was given up on a cartridge that was starting: %s", why)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("the master's caps never became routable")
}

// TEST1897: the installed-cartridge INVENTORY is NOT health-filtered. A
// master held unhealthy by its runtime identity probe still has its
// cartridges visible in the aggregate inventory (so a transient master
// flap does not make cartridges "disappear" from the engine's view), even
// though its caps are excluded from ROUTING.
func Test1897_unhealthy_master_inventory_retained_but_not_routable(t *testing.T) {
	engineRead, slaveWrite := createSocketPair(t)
	slaveRead, engineWrite := createSocketPair(t)

	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		serveDeferredIdentityAfter(t, reader, writer, []string{
			testCapIdentity,
			`cap:in="media:void";test;out="media:void"`,
		}, true, time.Hour) // not answered here: the master stays unhealthy
	}()

	// Joined without waiting for its answer, which this test's host holds back.
	sw, err := NewRelaySwitch([]SocketPair{
		{ID: "test-master-0", Read: engineRead, Write: engineWrite},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("construction must succeed for empty-cap initial notify: %v", err)
	}
	sw.StartBackgroundPump()

	deadline := time.Now().Add(15 * time.Second)
	unhealthy := false
	for time.Now().Before(deadline) {
		if ready, _ := hostReadyAndWhy(sw, 0); !ready {
			unhealthy = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !unhealthy {
		t.Fatalf("a master is unhealthy until its probe is answered")
	}

	// ROUTING: the unhealthy master's caps are excluded.
	sw.mu.Lock()
	_, ferr := sw.findMasterForCap(parsedCap(`cap:in="media:void";test;out="media:void"`), nil)
	sw.mu.Unlock()
	if ferr == nil {
		t.Fatalf("an unhealthy master's caps must NOT be routable")
	}

	// INVENTORY: the cartridge is STILL visible — inventory is NOT
	// health-filtered.
	inventory := sw.InstalledCartridges()
	found := false
	for _, c := range inventory {
		if c.Id == "test-cartridge" {
			found = true
			break
		}
	}
	if !found {
		ids := make([]string, 0, len(inventory))
		for _, c := range inventory {
			ids = append(ids, c.Id)
		}
		t.Fatalf("an unhealthy master's installed cartridges must remain visible in the inventory aggregate, got: %v", ids)
	}
}

// TEST7502: a cartridge one host serves and another host refuses, as a copy
// of it, stays in the inventory both ways: the attached record first, then the
// refused one with its reason.
func Test7502_a_refused_copy_of_a_served_cartridge_stays_in_the_inventory(t *testing.T) {
	served := testManifestWithCaps([]string{testCapIdentity})
	record := served["installed_cartridges"].([]interface{})[0].(map[string]interface{})
	copied := map[string]interface{}{}
	for k, v := range record {
		copied[k] = v
	}
	delete(copied, "cap_groups")
	copied["attachment_error"] = map[string]interface{}{
		"kind": "duplicate", "message": "there are two of it", "detected_at_unix_seconds": 0,
	}
	refused := map[string]interface{}{"discovered": true, "installed_cartridges": []interface{}{copied}}

	// The host that refuses it is there first.
	sockets := []SocketPair{}
	for i, manifest := range []map[string]interface{}{refused, served} {
		engineRead, slaveWrite := net.Pipe()
		slaveRead, engineWrite := net.Pipe()
		go func() {
			reader := NewFrameReader(slaveRead)
			writer := NewFrameWriter(slaveWrite)
			if !serveRelayHandshakeWith(t, reader, writer, manifest) {
				return
			}
			for {
				if _, err := reader.ReadFrame(); err != nil {
					return
				}
			}
		}()
		sockets = append(sockets, SocketPair{ID: fmt.Sprintf("test-master-%d", i), Read: engineRead, Write: engineWrite})
	}
	sw, err := joinedSwitch(sockets, HostPolicy{Network: NetworkPolicyFull})
	require.NoError(t, err)

	inventory := sw.InstalledCartridges()
	require.Len(t, inventory, 2, "the refusal is not hidden behind the served one")
	assert.Nil(t, inventory[0].AttachmentError)
	require.NotNil(t, inventory[1].AttachmentError)
	assert.Equal(t, "there are two of it", inventory[1].AttachmentError.Message)
	assert.Equal(t, inventory[0].Sha256, inventory[1].Sha256)
}

// TEST1898: the routable-capability watch (SubscribeCapabilities). A
// subscriber must receive the CURRENT routable cap set on subscribe even
// though it was rebuilt during construction — BEFORE any receiver existed
// (the watch must persist the value, i.e. send_replace semantics). The
// delivered snapshot must be the health-filtered routable set.
func Test1898_subscribe_capabilities_delivers_routable_set(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		if !serveRelayHandshake(t, reader, writer, []string{
			testCapIdentity,
			`cap:in="media:void";test;out="media:void"`,
		}) {
			return
		}
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	// Capabilities are rebuilt inside NewRelaySwitch — before we subscribe.
	sw, err := joinedSwitch([]SocketPair{
		{ID: "test-master-0", Read: engineRead, Write: engineWrite},
	}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("NewRelaySwitch: %v", err)
	}

	rx := sw.SubscribeCapabilities()
	watched := rx.Borrow()

	// Snapshot-identity check: the watch must mirror the synchronous
	// getter (same bytes from the same source). This catches the
	// send-vs-send_replace bug: the snapshot is rebuilt before any
	// subscriber exists, so the watch must persist it.
	if !bytes.Equal(watched, sw.Capabilities()) {
		t.Fatalf("the capability watch must deliver the same routable-set snapshot as Capabilities()\n watch=%s\n  cap=%s", watched, sw.Capabilities())
	}

	// Prove the snapshot is the live ROUTABLE set via dispatch conformance
	// (NOT a URN string comparison): a healthy, verified master makes its
	// advertised cap dispatchable.
	sw.mu.Lock()
	idx, ferr := sw.findMasterForCap(parsedCap(`cap:in="media:void";test;out="media:void"`), nil)
	sw.mu.Unlock()
	if ferr != nil || idx != 0 {
		t.Fatalf("the routable set the watch delivers must make the master's advertised cap dispatchable; got master %d (err=%v)", idx, ferr)
	}
}

// TEST1901: AddMaster runs an end-to-end identity probe on reattach
// of one that rejoins with a cartridge that gives no answer: nothing is routed
// to it, and its cartridge stays in the inventory as the host gave it.
func Test1901_add_master_reattach_verifies_identity(t *testing.T) {
	first := hostOf(t, "xpc-service", []string{"one"}, map[string]string{"one": hostEchoes}, true)
	sw, err := joinedSwitch([]SocketPair{first.pair}, HostPolicy{Network: NetworkPolicyFull})
	require.NoError(t, err)
	require.True(t, servesOwnCap(sw, "one"))
	sw.mu.Lock()
	sw.handleMasterDeath(0)
	sw.mu.Unlock()
	assert.False(t, servesOwnCap(sw, "one"), "nothing is routed to a host whose connection is gone")

	again := hostOf(t, "xpc-service", []string{"one"}, map[string]string{"one": "BROKEN"}, true)
	idx, err := sw.AddMaster(again.pair)
	require.NoError(t, err)
	require.Equal(t, 0, idx, "the same slot")
	require.Equal(t, "one", <-again.askedOf, "what it answered on its former connection does not count")
	require.Eventually(t, func() bool {
		_, why := hostReadyAndWhy(sw, 0)
		return strings.Contains(why, "[BROKEN] one is broken")
	}, 5*time.Second, time.Millisecond)
	assert.False(t, servesOwnCap(sw, "one"))
	assert.Nil(t, recordOf(t, sw, "one").AttachmentError)
}

// TEST25123: what comes late of a connection the slot has replaced is not taken
// for the new one's: its end does not end the new one.
func Test25123_the_end_of_a_former_connection_does_not_end_the_present_one(t *testing.T) {
	sw := switchWithAHost(t, standardHostClock)
	former := hostOf(t, "host", []string{"one"}, map[string]string{"one": hostEchoes}, true)
	_, err := joinHost(sw, former.pair)
	require.NoError(t, err)
	// The host hangs up, and its end stands in the switch's queue, unread, when
	// the host has already connected again.
	former.hangUp()
	require.Eventually(t, func() bool { return sw.SlotAcceptsAttach("host") }, 5*time.Second, time.Millisecond)
	present := hostOf(t, "host", []string{"one", "two"}, map[string]string{"one": hostEchoes}, true)
	idx, err := joinHost(sw, present.pair)
	require.NoError(t, err)

	// What is announced now is read after all that stood in the queue.
	present.announce(t, present.rows)
	present.announce(t, present.rows[:1])
	read := make(chan struct{})
	go func() {
		for seenBoth := false; ; {
			frame, err := sw.ReadFromMasters()
			if err != nil || frame.FrameType != FrameTypeRelayNotify {
				continue
			}
			said, err := frame.RelayNotifyManifest()
			if err != nil {
				continue
			}
			both := strings.Contains(string(said), `"id":"two"`)
			if seenBoth && !both {
				close(read)
				return
			}
			seenBoth = seenBoth || both
		}
	}()
	select {
	case <-read:
	case <-time.After(5 * time.Second):
		t.Fatal("the last announcement was not handed on")
	}
	ready, why := hostReadyAndWhy(sw, idx)
	assert.True(t, ready, why)
	assert.False(t, sw.SlotAcceptsAttach("host"), "the present connection is attached")
	assert.True(t, servesOwnCap(sw, "one"))
}

// TEST25133: what a host announces right behind its first word, while it joins,
// stands: its announcements are taken in the order they came.
func Test25133_the_second_announcement_of_a_joining_host_stands(t *testing.T) {
	sw := switchWithAHost(t, standardHostClock)
	sw.StartBackgroundPump()
	for n := range 300 {
		engineRead, slaveWrite := createSocketPair(t)
		slaveRead, engineWrite := createSocketPair(t)
		writer := NewFrameWriter(slaveWrite)
		for _, discovered := range []bool{false, true} {
			said := fmt.Sprintf(`{"discovered":%v,"installed_cartridges":[]}`, discovered)
			require.NoError(t, SendNotify(writer, []byte(said), DefaultLimits()))
		}
		idx, err := sw.AddMaster(SocketPair{ID: "joining", Read: engineRead, Write: engineWrite})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			sw.mu.Lock()
			defer sw.mu.Unlock()
			return sw.masters[idx].discovered
		}, 5*time.Second, 50*time.Microsecond, "join %d: the last word stands", n)
		slaveWrite.Close()
		slaveRead.Close()
		require.Eventually(t, func() bool { return sw.SlotAcceptsAttach("joining") }, 5*time.Second, 50*time.Microsecond)
	}
}

// TEST25134: a host that has connected and says nothing holds nothing up: another
// joins meanwhile, and the policy can be changed. It is given the one in force when
// it joins.
func Test25134_a_host_that_says_nothing_holds_nothing_up(t *testing.T) {
	sw := switchWithAHost(t, standardHostClock)
	engineRead, slaveWrite := createSocketPair(t)
	slaveRead, engineWrite := createSocketPair(t)
	joined := make(chan error, 2)
	go func() {
		_, err := sw.AddMaster(SocketPair{ID: "says nothing", Read: engineRead, Write: engineWrite})
		joined <- err
	}()
	time.Sleep(50 * time.Millisecond)
	beside := make(chan error, 2)
	go func() {
		beside <- sw.SetPolicy(HostPolicy{Network: NetworkPolicyOffline})
		other := hostOf(t, "other", nil, nil, false)
		_, err := sw.AddMaster(other.pair)
		beside <- err
	}()
	for range 2 {
		select {
		case err := <-beside:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("a host that says nothing holds up the rest")
		}
	}
	require.NoError(t, SendNotify(NewFrameWriter(slaveWrite), []byte(`{"discovered":true,"installed_cartridges":[]}`), DefaultLimits()))
	require.NoError(t, <-joined)
	given, err := NewFrameReader(slaveRead).ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, NewPolicyFrame(HostPolicy{Network: NetworkPolicyOffline}).Meta, given.Meta)
}

// TEST25124: the calls of a host that has become not ready are ended when its
// connection ends, like those of a ready one.
func Test25124_the_calls_of_a_host_no_longer_ready_end_with_its_connection(t *testing.T) {
	sw := switchWithAHost(t, standardHostClock)
	host := hostOf(t, "host", []string{"one"}, map[string]string{"one": hostEchoes}, true)
	idx, err := joinHost(sw, host.pair)
	require.NoError(t, err)
	answers := make(chan Frame, 1)
	sw.mu.Lock()
	err = sw.requests.Register(RequestKey{Xid: NewMessageIdFromUint(5), Rid: NewMessageIdRandom()}, NewRequestState(
		RequestRoutingEntry{DestinationMasterIdx: idx}, nil, answers, false, uint64(DefaultInitialCredit),
	))
	sw.mu.Unlock()
	require.NoError(t, err)
	sw.StartBackgroundPump()

	host.announce(t, []map[string]interface{}{{"id": "unreadable"}})
	require.Eventually(t, func() bool {
		ready, _ := hostReadyAndWhy(sw, idx)
		return !ready
	}, 5*time.Second, time.Millisecond)
	assert.Empty(t, answers, "a host that cannot be read keeps its calls")
	host.hangUp()
	select {
	case ended := <-answers:
		assert.Equal(t, "MASTER_DIED", ended.ErrorCode())
	case <-time.After(5 * time.Second):
		t.Fatal("the call is not ended")
	}
}

// TEST25165: what a switch writes to a host is numbered, each request's frames
// from 0 on, as a relay checks: the question it puts to the host, and a call of
// the engine, whatever numbers the engine gave. A new connection begins anew.
func Test25165_a_switch_numbers_what_it_writes_to_a_host(t *testing.T) {
	sw := switchWithAHost(t, standardHostClock)
	rid, xid := NewMessageIdRandom(), NewMessageIdFromUint(7)
	for range 2 {
		host := hostOf(t, "host", []string{"one"}, map[string]string{"one": hostEchoes}, true)
		_, err := joinHost(sw, host.pair)
		require.NoError(t, err)
		call := identityProbeFrames(rid, xid)
		capURN := ownCap("one")
		call[0].Cap = &capURN
		for _, frame := range call {
			frame.RoutingId, frame.Seq = nil, 3
			require.NoError(t, sw.SendToMaster(frame, nil))
		}
		got := make(map[string][]string)
		for len(got[rid.ToString()]) < len(call) {
			select {
			case frame := <-host.numbered:
				got[frame.rid] = append(got[frame.rid], frame.what)
			case <-time.After(5 * time.Second):
				t.Fatalf("the host was sent %v", got)
			}
		}
		require.Len(t, got, 2, "the question and the call")
		var want []string
		for number, kind := range []FrameType{FrameTypeReq, FrameTypeStreamStart, FrameTypeChunk, FrameTypeStreamEnd, FrameTypeEnd} {
			want = append(want, fmt.Sprintf("%v %d", kind, number))
		}
		for of, frames := range got {
			assert.Equal(t, want, frames, of)
		}
		host.hangUp()
		require.Eventually(t, func() bool { return sw.SlotAcceptsAttach("host") }, 5*time.Second, time.Millisecond)
	}
}

// =============================================================================
// Protocol v4: unified RequestTable, credit forwarding, counted no_route
// drops, protocol_stats(), and host protocol stats retention.
// =============================================================================

// TEST7085: The RelayNotify capabilities payload carries the host's
// protocol stats snapshot, surviving the wire round-trip.
func Test7085_relay_notify_carries_host_protocol_stats(t *testing.T) {
	counters := NewDropCounters()
	counters.Record(DropReasonNoRoute, FrameTypeChunk)
	counters.Record(DropReasonNoRoute, FrameTypeCredit)
	stragglers := NewStragglerCounters()
	stragglers.Record(FrameTypeCredit)
	stats := HostProtocolStats{
		Drops:                 counters.Snapshot(),
		Stragglers:            stragglers.Snapshot(),
		OutgoingRids:          3,
		IncomingRxids:         5,
		RoutingGcRunsTotal:    2,
		RoutingGcEvictedTotal: 7,
	}
	payload := RelayNotifyCapabilitiesPayload{Discovered: true, InstalledCartridges: []InstalledCartridgeRecord{}}.
		WithHostProtocolStats(stats)
	wireBytes, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	parsed, err := parseRelayNotifyPayload(wireBytes)
	if err != nil {
		t.Fatalf("payload must parse: %v", err)
	}
	got := parsed.HostProtocolStats
	if got == nil {
		t.Fatalf("host stats must survive the round trip")
	}
	if got.Drops.Total != 2 {
		t.Errorf("expected drops.total=2, got %d", got.Drops.Total)
	}
	if got.Drops.ByReason["no_route"] != 2 {
		t.Errorf("expected drops.by_reason[no_route]=2, got %v", got.Drops.ByReason)
	}
	if got.IncomingRxids != 5 {
		t.Errorf("expected incoming_rxids=5, got %d", got.IncomingRxids)
	}
	if got.RoutingGcEvictedTotal != 7 {
		t.Errorf("expected routing_gc_evicted_total=7, got %d", got.RoutingGcEvictedTotal)
	}

	// A payload WITHOUT stats (initial capability advertisement) still
	// parses — the field is a per-republish refresh, not a requirement.
	bare := RelayNotifyCapabilitiesPayload{Discovered: true, InstalledCartridges: []InstalledCartridgeRecord{}}
	bareBytes, err := json.Marshal(bare)
	if err != nil {
		t.Fatalf("marshal bare payload: %v", err)
	}
	parsedBare, err := parseRelayNotifyPayload(bareBytes)
	if err != nil {
		t.Fatalf("bare payload parses: %v", err)
	}
	if parsedBare.HostProtocolStats != nil {
		t.Errorf("expected no host stats on bare payload, got %+v", parsedBare.HostProtocolStats)
	}
}

// TEST7093: A response frame for a LIVE request whose external consumer is
// gone (dropped/timed-out caller future) is a counted channel_closed drop
// AND cancels the request upstream — the destination receives Cancel, the
// entry terminates as cancelled, and the cartridge stops producing for a
// dead channel instead of running to completion against it.
//
// This mirror has no execute_cap-style external-caller API (see
// RelaySwitch.requests' doc comment), so the registration execute_cap would
// perform — response channel + routing registered atomically BEFORE
// sending, then the REQ written to the destination master — is done by
// hand here, mirroring what runIdentityProbeViaRelay already does for the
// deferred-probe's own external registration.
func Test7093_dead_consumer_cancels_upstream(t *testing.T) {
	const capURN = "cap:effect=none"
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	type slaveOutcome struct {
		cancelID  MessageId
		sawCancel bool
		err       error
	}
	resultCh := make(chan slaveOutcome, 1)

	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		if !serveRelayHandshake(t, reader, writer, []string{capURN}) {
			resultCh <- slaveOutcome{err: fmt.Errorf("handshake failed")}
			return
		}

		// Serve one REQ: read it, then stream a non-terminal response
		// frame. The engine-side consumer will already be gone — the
		// switch must answer with Cancel on this connection.
		var req *Frame
		for {
			f, err := reader.ReadFrame()
			if err != nil || f == nil {
				resultCh <- slaveOutcome{err: fmt.Errorf("expected REQ: %v", err)}
				return
			}
			if f.FrameType == FrameTypeReq {
				req = f
				break
			}
		}
		logFrame := NewLog(req.Id, "info", AttributionClassInternal, "first result row", nil)
		logFrame.RoutingId = req.RoutingId
		if err := writer.WriteFrame(logFrame); err != nil {
			resultCh <- slaveOutcome{err: fmt.Errorf("write log: %v", err)}
			return
		}

		// The switch must now cancel this request (dead consumer).
		for {
			f, err := reader.ReadFrame()
			if err != nil || f == nil {
				resultCh <- slaveOutcome{err: fmt.Errorf("expected Cancel: %v", err)}
				return
			}
			if f.FrameType == FrameTypeCancel {
				resultCh <- slaveOutcome{sawCancel: true, cancelID: f.Id}
				return
			}
		}
	}()

	sw, err := joinedSwitch([]SocketPair{{ID: "test-master-0", Read: engineRead, Write: engineWrite}}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("NewRelaySwitch: %v", err)
	}
	sw.StartBackgroundPump()

	rid := NewMessageIdRandom()
	xid := NewMessageIdFromUint(atomic.AddUint64(&sw.xidCounter, 1))
	key := RequestKey{Xid: xid, Rid: rid}
	// Unbuffered and deliberately never read: simulates the caller
	// abandoning the request (a dropped/timed-out future) — the switch's
	// non-blocking deliverExternal send fails immediately, exactly the
	// "dead consumer" condition under test.
	ch := make(chan Frame)
	registeredCap := capURN

	sw.mu.Lock()
	state := NewRequestState(
		RequestRoutingEntry{SourceMasterIdx: nil, DestinationMasterIdx: 0},
		nil,
		ch,
		false,
		uint64(DefaultInitialCredit),
	).WithCapUrn(&registeredCap)
	if regErr := sw.requests.Register(key, state); regErr != nil {
		sw.mu.Unlock()
		t.Fatalf("register: %v", regErr)
	}
	req := NewReq(rid, capURN, []byte{}, "application/cbor")
	req.RoutingId = &xid
	if werr := sw.masters[0].socketWriter.WriteFrame(req); werr != nil {
		sw.mu.Unlock()
		t.Fatalf("write REQ: %v", werr)
	}
	sw.mu.Unlock()

	// The caller abandons the request: nobody will ever read `ch`.

	select {
	case res := <-resultCh:
		if res.err != nil {
			t.Fatalf("slave error: %v", res.err)
		}
		if !res.sawCancel {
			t.Fatalf("expected Cancel frame")
		}
		if res.cancelID.ToString() != rid.ToString() {
			t.Fatalf("cancel targets the abandoned request: got %s want %s", res.cancelID.ToString(), rid.ToString())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("slave must observe Cancel before timeout")
	}

	stats := sw.ProtocolStats()
	if got := stats.Drops.ByReason["channel_closed"]; got != 1 {
		t.Errorf("the abandoned frame is a counted channel_closed drop: got %d (%v)", got, stats.Drops.ByReason)
	}
	if got := stats.Requests.TerminatedByKind["cancelled"]; got != 1 {
		t.Errorf("the abandoned request terminates as cancelled — it never lingers: got %d", got)
	}
	if len(stats.Requests.Active) != 0 {
		t.Errorf("no state remains for the abandoned request (L7): %+v", stats.Requests.Active)
	}
}

// TEST7091: Host protocol stats carried by a master's RelayNotify are
// RETAINED by the switch (not parsed-and-discarded) and surface in
// ProtocolStats().Hosts keyed by master id; a master that has not yet
// advertised stats is absent from the map — never a zeroed placeholder.
func Test7091_switch_retains_host_protocol_stats_from_relay_notify(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	republish := make(chan struct{})
	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		if !serveRelayHandshake(t, reader, writer, []string{testCapIdentity}) {
			return
		}

		<-republish
		// Republish the SAME inventory (no cap change → no re-verify),
		// now carrying host protocol stats — the periodic refresh path.
		manifest := testManifestWithCaps([]string{testCapIdentity})
		manifest["host_protocol_stats"] = map[string]interface{}{
			"drops": map[string]interface{}{
				"total": 1,
				"by_reason": map[string]interface{}{
					"no_route": 1,
				},
			},
			"stragglers": map[string]interface{}{
				"total": 2,
				"by_frame_type": map[string]interface{}{
					"credit": 2,
				},
			},
			"outgoing_rids":            4,
			"incoming_rxids":           6,
			"incoming_to_peer_rids":    0,
			"outgoing_max_seq":         2,
			"routing_gc_runs_total":    1,
			"routing_gc_evicted_total": 9,
		}
		manifestJSON, err := json.Marshal(manifest)
		if err != nil {
			t.Errorf("marshal republish manifest: %v", err)
			return
		}
		if err := SendNotify(writer, manifestJSON, DefaultLimits()); err != nil {
			t.Errorf("republish SendNotify: %v", err)
			return
		}
		// Keep the connection open until the assertion side finishes.
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	sw, err := joinedSwitch([]SocketPair{{ID: "test-master-0", Read: engineRead, Write: engineWrite}}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("NewRelaySwitch: %v", err)
	}

	// The initial advertisement carried no host stats: absent, not zeroed.
	if hosts := sw.ProtocolStats().Hosts; len(hosts) != 0 {
		t.Fatalf("no host stats before a RelayNotify carries them, got %+v", hosts)
	}

	close(republish)
	sw.StartBackgroundPump()

	deadline := time.Now().Add(2 * time.Second)
	var got HostProtocolStats
	found := false
	for time.Now().Before(deadline) {
		if h, ok := sw.ProtocolStats().Hosts["test-master-0"]; ok {
			got = h
			found = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !found {
		t.Fatalf("host stats must surface in ProtocolStats().Hosts after RelayNotify")
	}

	if got.Drops.Total != 1 {
		t.Errorf("expected drops.total=1, got %d", got.Drops.Total)
	}
	if got.Drops.ByReason["no_route"] != 1 {
		t.Errorf("expected drops.by_reason[no_route]=1, got %v", got.Drops.ByReason)
	}
	if got.Stragglers.ByFrameType["credit"] != 2 {
		t.Errorf("benign stragglers surface separately from drops, got %v", got.Stragglers)
	}
	if got.IncomingRxids != 6 {
		t.Errorf("expected incoming_rxids=6, got %d", got.IncomingRxids)
	}
	if got.RoutingGcEvictedTotal != 9 {
		t.Errorf("expected routing_gc_evicted_total=9, got %d", got.RoutingGcEvictedTotal)
	}
}

// TEST7025: A flow frame for a request with no routing state is a counted
// no_route drop — not a protocol error and not a silent loss — observable
// in the protocol stats snapshot.
//
// The Rust reference constructs an empty (zero-master) RelaySwitch for
// this test; this Go mirror's NewRelaySwitch hard-rejects an empty
// cardinality list (a pre-existing, unrelated divergence — see TEST432),
// so a single capless connected master stands in. Neither dropped frame
// below references the master (both fail the routing-table lookup before
// any master index is touched), so the substitution changes nothing about
// the behavior under test.
func Test7025_unroutable_flow_frame_is_counted_drop(t *testing.T) {
	sw := buildSwitchWithNCaplessMasters(t, 1)

	// Response continuation (has XID) for a key that was never registered
	// (or already terminated): must be dropped + counted, never an error.
	orphan := NewProgress(NewMessageIdRandom(), 0.5, "orphan")
	orphanXid := NewMessageIdFromUint(999)
	orphan.RoutingId = &orphanXid
	sw.mu.Lock()
	result, err := sw.handleMasterFrame(0, orphan)
	sw.mu.Unlock()
	if err != nil {
		t.Fatalf("unroutable frame must not surface as an error (L6): %v", err)
	}
	if result != nil {
		t.Fatalf("nothing to deliver, got %+v", result)
	}

	// Request continuation (no XID) for an unknown RID: same law.
	chunk := newFrame(FrameTypeChunk, NewMessageIdRandom())
	streamID := "s"
	chunk.StreamId = &streamID
	zero := uint64(0)
	chunk.ChunkIndex = &zero
	chunk.Checksum = &zero
	sw.mu.Lock()
	result, err = sw.handleMasterFrame(0, chunk)
	sw.mu.Unlock()
	if err != nil {
		t.Fatalf("unknown request continuation must not error: %v", err)
	}
	if result != nil {
		t.Fatalf("nothing to deliver, got %+v", result)
	}

	stats := sw.ProtocolStats()
	if got := stats.Drops.ByReason["no_route"]; got != 2 {
		t.Fatalf("both drops counted, exactly once each (L8): got %d, %+v", got, stats.Drops)
	}
	if len(stats.Requests.Active) != 0 {
		t.Fatalf("expected no active requests, got %+v", stats.Requests.Active)
	}
}

// TEST8114: A flow frame that CROSSED its request's terminal in flight is a
// BENIGN straggler — the ordinary teardown race of credit-based flow control
// must not pollute the routing-anomaly alarm, nor the drop counters at all:
// the crossing is counted as a straggler, named by frame type. A frame for a
// RID the table never knew stays a no_route DROP (TEST7025).
func Test8114_straggler_for_terminated_request_is_benign_not_a_drop(t *testing.T) {
	sw := buildSwitchWithNCaplessMasters(t, 1)

	xid := NewMessageIdFromUint(21)
	rid := NewMessageIdRandom()
	key := RequestKey{Xid: xid, Rid: rid}
	ch := make(chan Frame, 1)
	sw.mu.Lock()
	if err := sw.requests.Register(key, NewRequestState(
		RequestRoutingEntry{SourceMasterIdx: nil, DestinationMasterIdx: 0},
		nil,
		ch,
		false,
		uint64(DefaultInitialCredit),
	)); err != nil {
		sw.mu.Unlock()
		t.Fatalf("registration must succeed: %v", err)
	}
	sw.mu.Unlock()

	progress := 1.0
	end := EndOkWith(rid, nil, &progress, nil)
	end.RoutingId = &xid
	sw.mu.Lock()
	if _, err := sw.handleMasterFrame(0, end); err != nil {
		sw.mu.Unlock()
		t.Fatalf("terminal must route: %v", err)
	}
	sw.mu.Unlock()
	select {
	case delivered := <-ch:
		if delivered.FrameType != FrameTypeEnd {
			t.Fatalf("expected END, got %d", delivered.FrameType)
		}
	default:
		t.Fatalf("END must reach the response channel")
	}

	// A response continuation (has XID) that raced the END.
	late := NewProgress(rid, 0.9, "late")
	late.RoutingId = &xid
	sw.mu.Lock()
	if _, err := sw.handleMasterFrame(0, late); err != nil {
		sw.mu.Unlock()
		t.Fatalf("post-terminal straggler must not error (L6): %v", err)
	}
	sw.mu.Unlock()

	// A request continuation (no XID) for the same terminated RID.
	chunk := newFrame(FrameTypeChunk, rid)
	streamID := "s"
	chunk.StreamId = &streamID
	zero := uint64(0)
	chunk.ChunkIndex = &zero
	chunk.Checksum = &zero
	sw.mu.Lock()
	if _, err := sw.handleMasterFrame(0, chunk); err != nil {
		sw.mu.Unlock()
		t.Fatalf("post-terminal continuation must not error: %v", err)
	}
	sw.mu.Unlock()

	// A duplicate terminal for the released request.
	dupEnd := EndOkWith(rid, nil, &progress, nil)
	dupEnd.RoutingId = &xid
	sw.mu.Lock()
	if _, err := sw.handleMasterFrame(0, dupEnd); err != nil {
		sw.mu.Unlock()
		t.Fatalf("duplicate terminal must not error: %v", err)
	}
	sw.mu.Unlock()

	stats := sw.ProtocolStats()
	if got := stats.Stragglers.Total; got != 3 {
		t.Fatalf("all three post-terminal frames counted as benign stragglers, got %d: %+v", got, stats.Stragglers)
	}
	if got := stats.Stragglers.ByFrameType["log"]; got != 1 {
		t.Fatalf("the late progress LOG is named by frame type, got %d", got)
	}
	if got := stats.Stragglers.ByFrameType["chunk"]; got != 1 {
		t.Fatalf("the late request continuation CHUNK is named by frame type, got %d", got)
	}
	if got := stats.Stragglers.ByFrameType["end"]; got != 1 {
		t.Fatalf("the duplicate terminal END is named by frame type, got %d", got)
	}
	if got := stats.Drops.Total; got != 0 {
		t.Fatalf("a terminated request's stragglers are benign — never drops: %+v", stats.Drops)
	}
}

// TEST8118: the flow ledger is a WINDOW — seeded with the request's
// negotiated initial credit, consumed by chunks, replenished by grants — and
// engine-originated frames sent through SendToMaster are recorded as its
// outbound half. Before this, engine grants and chunks bypassed the ledger
// entirely, so every healthy stream snapshot read as negative by exactly the
// un-seeded initial window.
func Test8118_send_to_master_records_outbound_flow_and_window(t *testing.T) {
	sw := buildSwitchWithNCaplessMasters(t, 1)

	xid := NewMessageIdFromUint(31)
	rid := NewMessageIdFromUint(310)
	key := RequestKey{Xid: xid, Rid: rid}
	sw.mu.Lock()
	if err := sw.requests.Register(key, NewRequestState(
		RequestRoutingEntry{SourceMasterIdx: nil, DestinationMasterIdx: 0},
		nil,
		nil,
		false,
		5, // negotiated window under test — odd-sized so seed arithmetic is visible
	)); err != nil {
		sw.mu.Unlock()
		t.Fatalf("registration must succeed: %v", err)
	}
	sw.mu.Unlock()

	// An outbound chunk and an outbound grant from the engine side. The
	// ledger records BEFORE the write, exactly like the inbound path records
	// before routing, so stats never depend on delivery succeeding.
	payload := []byte{0, 1, 2, 3, 4, 5, 6}
	checksum := ComputeChecksum(payload)
	chunk := NewChunk(rid, "s", 0, payload, 0, checksum)
	chunk.RoutingId = &xid
	_ = sw.SendToMaster(chunk, nil)

	streamID := "s"
	credit := NewCredit(rid, &streamID, 3, CreditDirectionResponse)
	credit.RoutingId = &xid
	_ = sw.SendToMaster(credit, nil)

	stats := sw.ProtocolStats()
	var found bool
	for _, req := range stats.Requests.Active {
		if req.Rid != rid.ToString() {
			continue
		}
		found = true
		var streamFound bool
		for _, st := range req.Streams {
			if st.StreamId == nil || *st.StreamId != "s" {
				continue
			}
			streamFound = true
			if st.Stats.ChunksOut != 1 {
				t.Fatalf("outbound chunk recorded, got %d", st.Stats.ChunksOut)
			}
			if st.Stats.BytesOut != 7 {
				t.Fatalf("outbound bytes recorded, got %d", st.Stats.BytesOut)
			}
			if st.Stats.CreditOutstanding != 5-1+3 {
				t.Fatalf("window = seed - chunks + grants, got %d", st.Stats.CreditOutstanding)
			}
		}
		if !streamFound {
			t.Fatalf("stream ledger must exist for the outbound flow: %+v", req.Streams)
		}
	}
	if !found {
		t.Fatalf("request must still be active: %+v", stats.Requests.Active)
	}
}

func Test7035_end_terminates_and_releases_all_state(t *testing.T) {
	sw := buildSwitchWithNCaplessMasters(t, 1)
	// The question its host answered as it joined ended too.
	before := sw.ProtocolStats().Requests.TerminatedByKind["end"]

	xid := NewMessageIdFromUint(11)
	rid := NewMessageIdRandom()
	key := RequestKey{Xid: xid, Rid: rid}
	ch := make(chan Frame, 1)
	sw.mu.Lock()
	if err := sw.requests.Register(key, NewRequestState(
		RequestRoutingEntry{SourceMasterIdx: nil, DestinationMasterIdx: 0},
		nil,
		ch,
		false,
		uint64(DefaultInitialCredit),
	)); err != nil {
		sw.mu.Unlock()
		t.Fatalf("registration must succeed: %v", err)
	}
	sw.mu.Unlock()

	if got := len(sw.ProtocolStats().Requests.Active); got != 1 {
		t.Fatalf("expected 1 active request, got %d", got)
	}

	// Terminal END arrives from the master side.
	progress := 1.0
	end := EndOkWith(rid, nil, &progress, nil)
	end.RoutingId = &xid
	sw.mu.Lock()
	_, err := sw.handleMasterFrame(0, end)
	sw.mu.Unlock()
	if err != nil {
		t.Fatalf("terminal must route: %v", err)
	}

	// The terminal was DELIVERED to the waiting channel...
	select {
	case delivered := <-ch:
		if delivered.FrameType != FrameTypeEnd {
			t.Fatalf("expected END frame, got %d", delivered.FrameType)
		}
		if got := delivered.FinalProgress(); got == nil || *got != 1.0 {
			t.Fatalf("expected final progress 1.0, got %v", got)
		}
	default:
		t.Fatalf("END must reach the response channel")
	}

	// ...and zero state remains (L7), with the lifecycle recorded.
	stats := sw.ProtocolStats()
	if len(stats.Requests.Active) != 0 {
		t.Fatalf("no live entry after END, got %+v", stats.Requests.Active)
	}
	if got := stats.Requests.TerminatedByKind["end"] - before; got != 1 {
		t.Fatalf("expected 1 end termination, got %d", got)
	}
	if len(stats.Requests.RecentTerminated) == 0 {
		t.Fatalf("terminated summary must be recorded")
	}
	summary := stats.Requests.RecentTerminated[len(stats.Requests.RecentTerminated)-1]
	if summary.Rid != rid.ToString() {
		t.Fatalf("expected summary.rid=%s, got %s", rid.ToString(), summary.Rid)
	}
	if summary.FramesIn != 1 {
		t.Fatalf("ingress recording captured the terminal frame: expected frames_in=1, got %d", summary.FramesIn)
	}

	// A follow-up frame for the released key is a BENIGN post-terminal
	// straggler — the expected teardown race, counted separately and never
	// as a drop; no_route stays reserved for RIDs the table never knew
	// (TEST8114).
	late := NewProgress(rid, 1.0, "late")
	late.RoutingId = &xid
	sw.mu.Lock()
	_, err = sw.handleMasterFrame(0, late)
	sw.mu.Unlock()
	if err != nil {
		t.Fatalf("post-terminal straggler must not error: %v", err)
	}
	postStats := sw.ProtocolStats()
	if got := postStats.Stragglers.ByFrameType["log"]; got != 1 {
		t.Fatalf("expected 1 benign straggler (log), got %d: %+v", got, postStats.Stragglers)
	}
	if got := postStats.Drops.Total; got != 0 {
		t.Fatalf("a just-terminated request's straggler is benign — never a drop: %+v", postStats.Drops)
	}
}

// TEST7036: After ERR, the same total-cleanup invariant holds as after
// END, with kind err.
func Test7036_err_terminates_and_releases_all_state(t *testing.T) {
	sw := buildSwitchWithNCaplessMasters(t, 1)

	xid := NewMessageIdFromUint(21)
	rid := NewMessageIdRandom()
	key := RequestKey{Xid: xid, Rid: rid}
	ch := make(chan Frame, 1)
	sw.mu.Lock()
	if err := sw.requests.Register(key, NewRequestState(
		RequestRoutingEntry{SourceMasterIdx: nil, DestinationMasterIdx: 0},
		nil,
		ch,
		false,
		uint64(DefaultInitialCredit),
	)); err != nil {
		sw.mu.Unlock()
		t.Fatalf("registration must succeed: %v", err)
	}
	sw.mu.Unlock()

	errFrame := NewErr(rid, "HANDLER_ERROR", AttributionClassInternal, "boom", nil)
	errFrame.RoutingId = &xid
	sw.mu.Lock()
	_, err := sw.handleMasterFrame(0, errFrame)
	sw.mu.Unlock()
	if err != nil {
		t.Fatalf("handleMasterFrame: %v", err)
	}

	select {
	case delivered := <-ch:
		if delivered.FrameType != FrameTypeErr {
			t.Fatalf("expected ERR frame, got %d", delivered.FrameType)
		}
		if delivered.ErrorCode() != "HANDLER_ERROR" {
			t.Fatalf("expected error code HANDLER_ERROR, got %q", delivered.ErrorCode())
		}
	default:
		t.Fatalf("ERR must reach the channel")
	}

	stats := sw.ProtocolStats()
	if len(stats.Requests.Active) != 0 {
		t.Fatalf("expected no active requests, got %+v", stats.Requests.Active)
	}
	if got := stats.Requests.TerminatedByKind["err"]; got != 1 {
		t.Fatalf("expected 1 err termination, got %d", got)
	}
}

// TEST7037: Cancelling a request terminates it AND its recursively-linked
// peer children — Cancel frames reach the destination, waiting channels
// get ERR CANCELLED, and zero state remains for parent or child.
func Test7037_cancel_cascades_to_children_and_cleans_all_state(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	cancelsCh := make(chan []MessageId, 1)
	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		if !serveRelayHandshake(t, reader, writer, []string{testCapIdentity}) {
			cancelsCh <- nil
			return
		}
		var cancels []MessageId
		for len(cancels) < 2 {
			f, err := reader.ReadFrame()
			if err != nil || f == nil {
				break
			}
			if f.FrameType == FrameTypeCancel {
				cancels = append(cancels, f.Id)
			}
		}
		cancelsCh <- cancels
	}()

	sw, err := joinedSwitch([]SocketPair{{ID: "test-master-0", Read: engineRead, Write: engineWrite}}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("switch with one master must construct: %v", err)
	}

	// Parent (engine-origin, has a waiting channel) + child peer call.
	parentXid := NewMessageIdFromUint(1)
	parentRid := NewMessageIdRandom()
	parentKey := RequestKey{Xid: parentXid, Rid: parentRid}
	childXid := NewMessageIdFromUint(2)
	childRid := NewMessageIdRandom()
	childKey := RequestKey{Xid: childXid, Rid: childRid}

	pch := make(chan Frame, 1)
	srcIdx := 0
	sw.mu.Lock()
	if err := sw.requests.Register(parentKey, NewRequestState(
		RequestRoutingEntry{SourceMasterIdx: nil, DestinationMasterIdx: 0},
		nil,
		pch,
		false,
		uint64(DefaultInitialCredit),
	)); err != nil {
		sw.mu.Unlock()
		t.Fatalf("register parent: %v", err)
	}
	if err := sw.requests.Register(childKey, NewRequestState(
		RequestRoutingEntry{SourceMasterIdx: &srcIdx, DestinationMasterIdx: 0},
		&srcIdx,
		nil,
		true,
		uint64(DefaultInitialCredit),
	)); err != nil {
		sw.mu.Unlock()
		t.Fatalf("register child: %v", err)
	}
	sw.requests.LinkChild(parentKey, childKey)
	sw.mu.Unlock()

	sw.CancelRequest(parentRid, UserCancelReason(false))

	// Parent's waiter observes ERR CANCELLED.
	select {
	case delivered := <-pch:
		if delivered.ErrorCode() != "CANCELLED" {
			t.Fatalf("expected error code CANCELLED, got %q", delivered.ErrorCode())
		}
	default:
		t.Fatalf("parent channel gets ERR")
	}

	// Both parent and child are fully released (L7), recorded cancelled.
	stats := sw.ProtocolStats()
	if len(stats.Requests.Active) != 0 {
		t.Fatalf("no state for parent or child remains: %+v", stats.Requests.Active)
	}
	if got := stats.Requests.TerminatedByKind["cancelled"]; got != 2 {
		t.Fatalf("expected 2 cancelled terminations, got %d", got)
	}

	// The destination master received Cancel for BOTH rids.
	var cancels []MessageId
	select {
	case cancels = <-cancelsCh:
	case <-time.After(5 * time.Second):
		t.Fatal("slave task timed out")
	}
	if len(cancels) != 2 {
		t.Fatalf("expected parent + cascaded child Cancel frames, got %d", len(cancels))
	}
	foundParent, foundChild := false, false
	for _, id := range cancels {
		if id.ToString() == parentRid.ToString() {
			foundParent = true
		}
		if id.ToString() == childRid.ToString() {
			foundChild = true
		}
	}
	if !foundParent || !foundChild {
		t.Fatalf("expected cancels for both parent and child rids, got %v", cancels)
	}
}

// TEST7038: Master death terminates every request routed to it with kind
// master_died, delivering synthetic MASTER_DIED ERRs to waiting channels
// and leaving zero state.
func Test7038_master_death_terminates_pending_requests(t *testing.T) {
	engineRead, slaveWrite := net.Pipe()
	slaveRead, engineWrite := net.Pipe()

	go func() {
		reader := NewFrameReader(slaveRead)
		writer := NewFrameWriter(slaveWrite)
		if !serveRelayHandshake(t, reader, writer, []string{testCapIdentity}) {
			return
		}
		// Keep the connection alive until the test drops it.
		for {
			if _, err := reader.ReadFrame(); err != nil {
				return
			}
		}
	}()

	sw, err := joinedSwitch([]SocketPair{{ID: "test-master-0", Read: engineRead, Write: engineWrite}}, HostPolicy{Network: NetworkPolicyFull})
	if err != nil {
		t.Fatalf("switch with one master must construct: %v", err)
	}

	xid := NewMessageIdFromUint(5)
	rid := NewMessageIdRandom()
	key := RequestKey{Xid: xid, Rid: rid}
	ch := make(chan Frame, 1)
	sw.mu.Lock()
	if err := sw.requests.Register(key, NewRequestState(
		RequestRoutingEntry{SourceMasterIdx: nil, DestinationMasterIdx: 0},
		nil,
		ch,
		false,
		uint64(DefaultInitialCredit),
	)); err != nil {
		sw.mu.Unlock()
		t.Fatalf("register: %v", err)
	}
	sw.handleMasterDeath(0)
	sw.mu.Unlock()

	select {
	case delivered := <-ch:
		if delivered.ErrorCode() != "MASTER_DIED" {
			t.Fatalf("expected error code MASTER_DIED, got %q", delivered.ErrorCode())
		}
	default:
		t.Fatalf("synthetic ERR must be delivered")
	}

	stats := sw.ProtocolStats()
	if len(stats.Requests.Active) != 0 {
		t.Fatalf("zero state remains (L7), got %+v", stats.Requests.Active)
	}
	if got := stats.Requests.TerminatedByKind["master_died"]; got != 1 {
		t.Fatalf("expected 1 master_died termination, got %d", got)
	}
	if len(stats.Requests.RecentTerminated) == 0 {
		t.Fatalf("expected a recorded terminated summary")
	}
	summary := stats.Requests.RecentTerminated[len(stats.Requests.RecentTerminated)-1]
	if summary.Rid != rid.ToString() {
		t.Fatalf("expected summary.rid=%s, got %s", rid.ToString(), summary.Rid)
	}
}
