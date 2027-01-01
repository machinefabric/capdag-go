package bifaci

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/urn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// capGroupsFromUrns builds a single-group cap_groups slice from cap URN
// strings, mirroring the reference test helper. A URN that fails to parse is a
// test-fixture bug — fail hard.
func capGroupsFromUrns(t *testing.T, urns []string) []CapGroup {
	t.Helper()
	caps := make([]cap.Cap, 0, len(urns))
	for _, u := range urns {
		parsed, err := urn.NewCapUrnFromString(u)
		require.NoErrorf(t, err, "invalid cap URN in test fixture %q", u)
		caps = append(caps, *cap.NewCap(parsed, "test", []string{"test"}))
	}
	return []CapGroup{{Name: "test", Caps: caps}}
}

// readNotifyIDs reads frames from the engine side of the relay until a
// RelayNotify arrives, then returns the ids of the cartridges it advertises.
func readNotifyIDs(t *testing.T, r *FrameReader) []string {
	t.Helper()
	for {
		frame, err := r.ReadFrame()
		if err != nil {
			return nil
		}
		if frame.FrameType != FrameTypeRelayNotify {
			continue
		}
		manifest, err := frame.RelayNotifyManifest()
		require.NoError(t, err)
		var payload RelayNotifyCapabilitiesPayload
		require.NoError(t, json.Unmarshal(manifest, &payload))
		ids := make([]string, 0, len(payload.InstalledCartridges))
		for _, c := range payload.InstalledCartridges {
			ids = append(ids, c.Id)
		}
		return ids
	}
}

func containsString(haystack []string, needle string) bool {
	for _, s := range haystack {
		if s == needle {
			return true
		}
	}
	return false
}

// TEST1871: SyncRoster updates the LIVE host inventory in place — the engine sees an added registered-dir cartridge via a fresh RelayNotify without reconnecting, and a subsequent empty sync removes it. This is the macOS-XPC `syncDiscoveryOutcomes` parity path the daemon uses after a registry verdict flips a held cartridge to Listed.
func Test1871_sync_roster_adds_and_removes_registered_dir_live(t *testing.T) {
	// A valid registered-dir cartridge (hashable dir + cartridge.json).
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(
		filepath.Join(dir, "cartridge.json"),
		[]byte(`{"name":"latejoiner","version":"1.0.0","channel":"release","registry_url":null,"entry":"bin","installed_at":"2026-01-01T00:00:00Z","installed_from":"dev"}`),
		0o644,
	))
	entry := filepath.Join(dir, "bin")
	require.NoError(t, os.WriteFile(entry, []byte("#!/bin/sh\n"), 0o755))

	host := newTestHost()
	handle := host.ProcessHandle()

	// Relay pipe pair: the engine side reads RelayNotify frames the host emits.
	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()

	type snapshots struct {
		initial     []string
		afterAdd    []string
		afterRemove []string
	}
	resultCh := make(chan snapshots, 1)

	// Engine side: collect the cartridge ids advertised across RelayNotify
	// frames, sending the two SyncRoster commands between reads.
	go func() {
		r := NewFrameReader(engineRead)

		// Initial RelayNotify (empty roster).
		initial := readNotifyIDs(t, r)

		// Add the cartridge live.
		handle.SyncRoster(Roster{Attached: []RegisteredDirSpec{{
			EntryPoint:  entry,
			VersionDir:  dir,
			Sha256:      hashOf(dir),
			Id:          "latejoiner",
			Channel:     CartridgeChannelRelease,
			RegistryURL: nil,
			Version:     "1.0.0",
			CapGroups:   capGroupsFromUrns(t, []string{`cap:in="media:void";late;out="media:void"`}),
		}}})
		afterAdd := readNotifyIDs(t, r)

		// Remove it again (empty roster).
		handle.SyncRoster(Roster{})
		afterRemove := readNotifyIDs(t, r)

		// Drop the relay so the host's Run loop exits.
		engineWrite.Close()
		engineRead.Close()

		resultCh <- snapshots{initial: initial, afterAdd: afterAdd, afterRemove: afterRemove}
	}()

	// Drive the host until the engine side drops the relay.
	_ = host.Run(relayRead, relayWrite, nil)
	relayRead.Close()
	relayWrite.Close()

	res := <-resultCh

	assert.False(t, containsString(res.initial, "latejoiner"),
		"cartridge must be absent before the sync; got %v", res.initial)
	assert.True(t, containsString(res.afterAdd, "latejoiner"),
		"SyncRoster must add the cartridge to the live inventory; got %v", res.afterAdd)
	assert.False(t, containsString(res.afterRemove, "latejoiner"),
		"an empty SyncRoster must retire the cartridge; got %v", res.afterRemove)
}

// rosterFixture is a host holding one cartridge registered from a directory,
// whose process runs, and the spec it was registered with.
func rosterFixture(t *testing.T) (*CartridgeHost, RegisteredDirSpec, *relayOutbound) {
	t.Helper()
	dir := t.TempDir()
	entry := filepath.Join(dir, "bin")
	require.NoError(t, os.WriteFile(entry, []byte("#!/bin/sh\n"), 0o755))
	spec := RegisteredDirSpec{
		EntryPoint: entry,
		VersionDir: dir,
		Id:         "rostered",
		Channel:    CartridgeChannelRelease,
		Version:    "1.0.0",
		Sha256:     hashOf(dir),
		CapGroups:  capGroupsFromUrns(t, []string{rosteredCap}),
	}
	host := newTestHost()
	host.startCartridge = neverStarts
	host.RegisterCartridgeDir(spec)
	out := &relayOutbound{ch: make(chan *Frame, 64)}
	first := callTo(t, host, 0, out)
	require.Empty(t, startedRunning(host, 0, out))
	endCall(host, 0, first, out)
	drainFrames(out)
	return host, spec, out
}

const rosteredCap = `cap:in="media:void";out="media:void";rostered`

// neverStarts is a start that is still under way: a test says itself what a
// start came to (startedRunning, or startEndedLocked with its own outcome).
func neverStarts(startSpec, *cartridgeStart) startOutcome { select {} }

// callTo makes a call to the cartridge at idx, as a switch does: its REQ,
// addressed, and the end of its body.
func callTo(t *testing.T, h *CartridgeHost, idx int, out *relayOutbound) *Frame {
	t.Helper()
	req := NewReq(NewMessageIdRandom(), rosteredCap, []byte{}, "text/plain")
	xid := NewMessageIdFromUint(uint64(len(h.incomingRxids)) + 1)
	req.RoutingId = &xid
	CartridgeAddressOf(h.cartridges[idx].installedIdentity).Stamp(req)
	require.NoError(t, h.handleRelayFrame(req, out))
	end := NewEnd(req.Id, nil)
	end.RoutingId = &xid
	require.NoError(t, h.handleRelayFrame(end, out))
	return req
}

// endCall is the cartridge at idx ending its answer to req.
func endCall(h *CartridgeHost, idx int, req *Frame, out *relayOutbound) {
	end := NewEnd(req.Id, nil)
	end.RoutingId = req.RoutingId
	h.handleCartridgeFrame(idx, end, out)
}

// startedRunning is the start of the cartridge at idx having ended with a
// process that runs; it gives the frames the process was sent.
func startedRunning(h *CartridgeHost, idx int, out *relayOutbound) []*Frame {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.cartridges[idx]
	h.startEndedLocked(idx, &startOutcome{start: c.start, process: &cartridgeProcess{
		path: c.path, limits: DefaultLimits(), poolStates: make(PoolStates), capGroups: c.capGroups,
	}}, out)
	return nil
}

// drainFrames takes what the host has sent its relay.
func drainFrames(out *relayOutbound) []*Frame {
	var frames []*Frame
	for len(out.ch) > 0 {
		frames = append(frames, <-out.ch)
	}
	return frames
}

// lastAnnounced is the last thing the host announced, and the ERRs it answered
// with, of everything it has sent.
func lastAnnounced(t *testing.T, out *relayOutbound) (*RelayNotifyCapabilitiesPayload, []*Frame) {
	t.Helper()
	var said *RelayNotifyCapabilitiesPayload
	var errs []*Frame
	for _, frame := range drainFrames(out) {
		switch frame.FrameType {
		case FrameTypeRelayNotify:
			manifest, err := frame.RelayNotifyManifest()
			require.NoError(t, err)
			said, err = parseRelayNotifyPayload(manifest)
			require.NoError(t, err)
		case FrameTypeErr:
			errs = append(errs, frame)
		}
	}
	return said, errs
}

// refusedAs is spec's record in a roster that refuses it as kind.
func refusedAs(spec RegisteredDirSpec, kind CartridgeAttachmentErrorKind) RefusedCartridge {
	return RefusedCartridge{VersionDir: spec.VersionDir, Record: InstalledCartridgeRecord{
		RegistryURL: spec.RegistryURL, Id: spec.Id, Channel: string(spec.Channel), Version: spec.Version, Sha256: spec.Sha256,
		AttachmentError: (&Refusal{Kind: kind, Message: "refused as " + string(kind)}).At(0),
	}}
}

// TEST1945: a roster that no longer holds a busy cartridge lets it finish: it
// leaves the announcement and takes no new call at once, its process is not
// killed, and it is stopped when the last call it serves has ended.
//
// The incident this pins: a transient registry outage shrank the roster and the
// host killed three cartridges outright, ERRing every request they were
// serving.
func Test1945_roster_retire_drains_a_busy_cartridge_before_killing_it(t *testing.T) {
	host, _, out := rosterFixture(t)
	first, second := callTo(t, host, 0, out), callTo(t, host, 0, out)

	host.syncRoster(Roster{}, out)
	said, errs := lastAnnounced(t, out)
	assert.Empty(t, said.InstalledCartridges, "a retired cartridge leaves the announcement at once")
	assert.Empty(t, errs, "and the calls it serves go on")
	assert.True(t, host.cartridges[0].running())

	late := callTo(t, host, 0, out)
	_, errs = lastAnnounced(t, out)
	require.Len(t, errs, 1, "it takes no new call")
	assert.True(t, errs[0].Id.Equals(late.Id))
	assert.Equal(t, "CARTRIDGE_RETIRED", errs[0].ErrorCode())

	endCall(host, 0, first, out)
	assert.True(t, host.cartridges[0].running(), "one call is still served")
	endCall(host, 0, second, out)
	assert.False(t, host.cartridges[0].running(), "it is stopped when its last call has ended")
	assert.Nil(t, host.cartridges[0].process)
	_, errs = lastAnnounced(t, out)
	assert.Empty(t, errs)
}

// TEST1946: an idle cartridge the roster no longer holds is stopped at once.
func Test1946_roster_retire_kills_an_idle_cartridge_as_retired(t *testing.T) {
	host, _, out := rosterFixture(t)
	host.syncRoster(Roster{}, out)
	assert.False(t, host.cartridges[0].running())
	assert.True(t, host.cartridges[0].retired())
}

// TEST1947: a roster that flaps — retire, then restore the same identity — keeps
// the same live process, with its warm model and the work queued on it.
func Test1947_roster_flap_cancels_retirement_instead_of_respawning(t *testing.T) {
	host, spec, out := rosterFixture(t)
	busy := callTo(t, host, 0, out)
	process := host.cartridges[0].process
	host.syncRoster(Roster{}, out)
	require.NotNil(t, host.cartridges[0].drainingSince)

	host.syncRoster(Roster{Attached: []RegisteredDirSpec{spec}}, out)
	require.Len(t, host.cartridges, 1, "the restored identity is the cartridge it was")
	assert.True(t, host.cartridges[0].attached())
	assert.Nil(t, host.cartridges[0].drainingSince)
	endCall(host, 0, busy, out)
	assert.True(t, host.cartridges[0].running(), "and it is not stopped when its call ends")
	assert.Same(t, process, host.cartridges[0].process)
}
