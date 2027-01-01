package bifaci

// A host starting, keeping the calls of, refusing and stopping its cartridges
// (hosted.go), and discovery's policy. Where the start itself is what is tested
// the cartridge is a process: this test binary, playing a stand-in.

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/machinefabric/capdag-go/standard"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// standInEnv makes this test binary a cartridge: "serves" answers every call
// with an END, "garbles" greets and then echoes something else than it is sent,
// "mute" greets and answers nothing.
const standInEnv = "CAPDAG_TEST_STAND_IN"

const standInManifest = `{"name":"standin","version":"1.0.0","channel":"release","registry_url":null,"description":"Stands in","cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"The input data, unchanged"}]}]}]}`

func playStandIn(how string) int {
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

// placeStandIn writes, in a folder of its own under root, a cartridge that runs
// before it plays how, and notes each of its starts in the folder's "starts".
func placeStandIn(t *testing.T, dir, before, how string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the stand-ins are shell scripts")
	}
	binary, err := os.Executable()
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	entry := filepath.Join(dir, "cart")
	script := fmt.Sprintf("#!/bin/sh\necho started >> '%s.starts'\n%s\n%s=%s exec '%s'\n", dir, before, standInEnv, how, binary)
	require.NoError(t, os.WriteFile(entry, []byte(script), 0o755))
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

func standInSpec(t *testing.T, id, before, how string) RegisteredDirSpec {
	t.Helper()
	dir := filepath.Join(t.TempDir(), id)
	entry := placeStandIn(t, dir, before, how)
	return RegisteredDirSpec{
		EntryPoint: entry, VersionDir: dir, Id: id, Channel: CartridgeChannelRelease, Version: "1.0.0",
		Sha256: hashOf(dir), CapGroups: capGroupsFromUrns(t, []string{standard.CapIdentity}),
	}
}

// relayedHost is a host that runs, with a test at the other end of its relay.
type relayedHost struct {
	handle *CartridgeProcessHandle
	writer *FrameWriter
	frames chan *Frame
}

func runHost(t *testing.T, host *CartridgeHost) *relayedHost {
	t.Helper()
	relayRead, engineWrite := net.Pipe()
	engineRead, relayWrite := net.Pipe()
	r := &relayedHost{handle: host.ProcessHandle(), writer: NewFrameWriter(engineWrite), frames: make(chan *Frame, 1024)}
	over := make(chan struct{})
	go func() {
		defer close(over)
		_ = host.Run(relayRead, relayWrite, nil)
	}()
	go func() {
		reader := NewFrameReader(engineRead)
		for {
			frame, err := reader.ReadFrame()
			if err != nil {
				close(r.frames)
				return
			}
			r.frames <- frame
		}
	}()
	t.Cleanup(func() {
		engineWrite.Close()
		<-over
		relayWrite.Close()
	})
	return r
}

// call calls the identity capability of a cartridge.
func (r *relayedHost) call(t *testing.T, target CartridgeAddress) MessageId {
	t.Helper()
	rid, xid := NewMessageIdRandom(), NewMessageIdFromUint(uint64(time.Now().UnixNano()))
	frames := identityProbeFrames(rid, xid)
	target.Stamp(frames[0])
	for _, frame := range frames {
		require.NoError(t, r.writer.WriteFrame(frame))
	}
	return rid
}

// ends waits for the next call to end, and gives the frame that ended it.
func (r *relayedHost) ends(t *testing.T, within time.Duration) *Frame {
	t.Helper()
	deadline := time.After(within)
	for {
		select {
		case frame, open := <-r.frames:
			require.True(t, open, "the host ended")
			if frame.FrameType.IsTerminal() {
				return frame
			}
		case <-deadline:
			t.Fatalf("no call ended within %v", within)
		}
	}
}

// TEST25156: a start that takes long holds up no other cartridge of its host:
// another one answers while it goes on, and the call that waited is answered
// once it has started.
func Test25156_another_cartridge_answers_while_one_starts_for_long(t *testing.T) {
	slow, quick := standInSpec(t, "slow", "sleep 2", "serves"), standInSpec(t, "quick", "", "serves")
	host := newTestHost()
	host.TakeRoster(Roster{Attached: []RegisteredDirSpec{slow, quick}})
	relay := runHost(t, host)
	waited := relay.call(t, slow.Address())
	began := time.Now()
	answered := relay.call(t, quick.Address())

	first := relay.ends(t, 10*time.Second)
	assert.True(t, first.Id.Equals(answered), "the other cartridge is answered first")
	assert.Less(t, time.Since(began), 2*time.Second, "while the first still starts")
	second := relay.ends(t, 10*time.Second)
	assert.True(t, second.Id.Equals(waited))
	assert.Equal(t, FrameTypeEnd, second.FrameType, second.ErrorMessage())
}

// TEST25157: a cartridge that greets its host and then does not pass the
// identity check is refused at its start, with what was wrong, and the call that
// started it is told.
func Test25157_a_cartridge_with_a_wrong_echo_is_refused_at_its_start(t *testing.T) {
	spec := standInSpec(t, "garbled", "", "garbles")
	host := newTestHost()
	host.TakeRoster(Roster{Attached: []RegisteredDirSpec{spec}})
	relay := runHost(t, host)
	called := relay.call(t, spec.Address())

	told := relay.ends(t, 10*time.Second)
	assert.True(t, told.Id.Equals(called))
	assert.Equal(t, "CARTRIDGE_REFUSED", told.ErrorCode())
	assert.Contains(t, told.ErrorMessage(), "identity verification failed")
	said := host.Announcement().InstalledCartridges
	require.Len(t, said, 1)
	require.NotNil(t, said[0].AttachmentError)
	assert.Equal(t, CartridgeAttachmentErrorKindIdentityRejected, said[0].AttachmentError.Kind)
	assert.Equal(t, told.ErrorMessage(), said[0].AttachmentError.Message)
	assert.Equal(t, []string{standard.CapIdentity}, said[0].DeclaredCaps)

	// Within one picture it is not started again.
	relay.call(t, spec.Address())
	assert.Equal(t, "CARTRIDGE_REFUSED", relay.ends(t, 5*time.Second).ErrorCode())
	assert.Equal(t, 1, timesStarted(spec.VersionDir))
}

// TEST25158: a cartridge disabled while it starts is stopped when the start
// ends, and stays disabled; the calls that waited are told why.
func Test25158_a_cartridge_disabled_while_it_starts_stays_disabled(t *testing.T) {
	spec := standInSpec(t, "slow", "sleep 1", "serves")
	host := newTestHost()
	host.TakeRoster(Roster{Attached: []RegisteredDirSpec{spec}})
	relay := runHost(t, host)
	called := relay.call(t, spec.Address())
	require.Eventually(t, func() bool { return timesStarted(spec.VersionDir) == 1 }, 5*time.Second, 5*time.Millisecond)
	relay.handle.SyncRoster(Roster{Refused: []InstalledCartridgeRecord{refusedAs(spec, CartridgeAttachmentErrorKindDisabled)}})

	told := relay.ends(t, 10*time.Second)
	assert.True(t, told.Id.Equals(called))
	assert.Equal(t, "CARTRIDGE_REFUSED", told.ErrorCode())
	assert.Equal(t, "refused as disabled", told.ErrorMessage())
	said := host.Announcement().InstalledCartridges
	require.Len(t, said, 1, "it is said once")
	assert.Equal(t, CartridgeAttachmentErrorKindDisabled, said[0].AttachmentError.Kind)
	assert.False(t, said[0].RuntimeStats.Running)
}

// TEST25159: a refused cartridge is tried again when the host looks again, and
// not before.
func Test25159_a_refused_cartridge_is_tried_again_when_the_host_looks_again(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "mended")
	spec := standInSpec(t, "mended", fmt.Sprintf("test -e '%s' || exit 3", dir), "serves")
	host := newTestHost()
	host.TakeRoster(Roster{Attached: []RegisteredDirSpec{spec}})
	relay := runHost(t, host)
	relay.call(t, spec.Address())
	told := relay.ends(t, 10*time.Second)
	assert.Equal(t, "CARTRIDGE_UNAVAILABLE", told.ErrorCode())
	assert.Contains(t, told.ErrorMessage(), "ended while starting (exit code 3)")

	require.NoError(t, os.MkdirAll(dir, 0o755))
	relay.call(t, spec.Address())
	assert.Equal(t, FrameTypeErr, relay.ends(t, 5*time.Second).FrameType, "a refusal lasts until the host looks again")
	relay.handle.SyncRoster(Roster{Attached: []RegisteredDirSpec{spec}})
	relay.call(t, spec.Address())
	ended := relay.ends(t, 10*time.Second)
	assert.Equal(t, FrameTypeEnd, ended.FrameType, ended.ErrorMessage())
}

// TEST25160: the same version installed again with other bytes is another
// cartridge: it is addressed by its own identity, and the old one finishes the
// call it serves.
func Test25160_the_same_version_with_other_bytes_is_another_cartridge(t *testing.T) {
	host, spec, out := rosterFixture(t)
	busy := callTo(t, host, 0, out)
	again := spec
	again.Sha256 = strings.Repeat("b", 64)
	host.syncRoster(Roster{Attached: []RegisteredDirSpec{again}}, out)

	said, errs := lastAnnounced(t, out)
	assert.Empty(t, errs)
	require.Len(t, said.InstalledCartridges, 1)
	assert.Equal(t, again.Sha256, said.InstalledCartridges[0].Sha256)
	assert.False(t, said.InstalledCartridges[0].RuntimeStats.Running, "the new one has its own process")
	require.True(t, host.cartridges[0].running(), "the old one finishes")
	callTo(t, host, 1, out)
	assert.True(t, host.cartridges[1].starting(), "a call of the new one starts the new one")
	endCall(host, 0, busy, out)
	assert.False(t, host.cartridges[0].running())
}

// TEST25161: the rest of the frames of a call the host refused are stragglers
// of a call that has ended, never counted as lost. One the host refused without
// ever taking it up tells why as well.
func Test25161_the_frames_of_a_refused_call_are_not_counted_as_lost(t *testing.T) {
	host, spec, out := rosterFixture(t)
	never := spec
	never.Id, never.VersionDir = "never", "/never"
	host.syncRoster(Roster{Refused: []InstalledCartridgeRecord{
		refusedAs(spec, CartridgeAttachmentErrorKindNotListed), refusedAs(never, CartridgeAttachmentErrorKindManifestInvalid),
	}}, out)
	for _, target := range []CartridgeAddress{spec.Address(), never.Address(), {Id: "nobody", Channel: CartridgeChannelRelease, Version: "1.0.0", Sha256: "aa"}} {
		rid, xid := NewMessageIdRandom(), NewMessageIdFromUint(9)
		frames := identityProbeFrames(rid, xid)
		target.Stamp(frames[0])
		for _, frame := range frames {
			require.NoError(t, host.handleRelayFrame(frame, out))
		}
	}
	_, errs := lastAnnounced(t, out)
	var told []string
	for _, err := range errs {
		told = append(told, err.ErrorCode()+" "+err.ErrorMessage())
	}
	require.Len(t, told, 3)
	assert.Equal(t, []string{"CARTRIDGE_REFUSED refused as not_listed", "CARTRIDGE_UNAVAILABLE refused as manifest_invalid"}, told[:2])
	assert.Contains(t, told[2], "CARTRIDGE_NOT_FOUND")
	assert.Zero(t, host.ProtocolStats().Drops.Total)
	assert.Equal(t, uint64(12), host.ProtocolStats().Stragglers.Total, "four frames of each")
}

// TEST25162: a call kept for its cartridge's start is cancelled: it ends with
// the cancel's terminal and is never delivered, and the start goes on for the
// others, which are delivered in order. A cancel and the closing of a live input
// reach a running cartridge, and what the request had asked of others is
// cancelled too. Calls that end with their cartridge end in their flow's order.
func Test25162_a_kept_call_that_is_cancelled_is_never_delivered(t *testing.T) {
	host, spec, out := rosterFixture(t)
	other := spec
	other.VersionDir, other.Id = "/other", "other"
	host.syncRoster(Roster{Attached: []RegisteredDirSpec{spec, other}}, out)
	first, cancelled, last := callTo(t, host, 1, out), callTo(t, host, 1, out), callTo(t, host, 1, out)
	drainFrames(out)
	cancel := NewCancelFrame(cancelled.Id, CancelReason{})
	cancel.RoutingId = cancelled.RoutingId
	require.NoError(t, host.handleRelayFrame(cancel, out))
	_, errs := lastAnnounced(t, out)
	require.Len(t, errs, 1)
	assert.True(t, errs[0].Id.Equals(cancelled.Id))
	assert.Equal(t, "CANCELLED", errs[0].ErrorCode())
	require.True(t, host.cartridges[1].starting(), "the start goes on")

	startedRunning(host, 1, out)
	peer := NewReq(NewMessageIdRandom(), "cap:peer", nil, "text/plain")
	peer.Meta = map[string]interface{}{"parent_rid": last.Id.AsBytes()}
	peer.Seq = 5
	host.handleCartridgeFrame(1, peer, out)
	drainFrames(out)
	closing := NewCloseStreamFrame(first.Id, nil)
	closing.RoutingId = first.RoutingId
	require.NoError(t, host.handleRelayFrame(closing, out))
	cancel = NewCancelFrame(last.Id, CancelReason{})
	cancel.RoutingId = last.RoutingId
	require.NoError(t, host.handleRelayFrame(cancel, out))
	said := drainFrames(out)
	require.Len(t, said, 1)
	assert.Equal(t, FrameTypeCancel, said[0].FrameType)
	assert.True(t, said[0].Id.Equals(peer.Id), "what it had asked of others")
	var given []string
	for process := host.cartridges[1].process; len(process.writerCh) > 0; {
		frame := <-process.writerCh
		given = append(given, fmt.Sprintf("%v %v", frame.FrameType, map[string]string{first.Id.ToString(): "first", cancelled.Id.ToString(): "cancelled", last.Id.ToString(): "last"}[frame.Id.ToString()]))
	}
	assert.Equal(t, []string{
		fmt.Sprintf("%v ", FrameTypePolicy),
		fmt.Sprintf("%v first", FrameTypeReq), fmt.Sprintf("%v first", FrameTypeEnd),
		fmt.Sprintf("%v last", FrameTypeReq), fmt.Sprintf("%v last", FrameTypeEnd),
		fmt.Sprintf("%v first", FrameTypeCloseStream), fmt.Sprintf("%v last", FrameTypeCancel),
	}, given)

	kill := NewCancelFrame(first.Id, CancelReason{ForceKill: true})
	kill.RoutingId = first.RoutingId
	require.NoError(t, host.handleRelayFrame(kill, out))
	assert.False(t, host.cartridges[1].running(), "a cancel that says so kills the process")
	_, errs = lastAnnounced(t, out)
	next := make(map[string]uint64)
	for _, err := range errs {
		next[err.Id.ToString()] = err.Seq
	}
	assert.Equal(t, map[string]uint64{first.Id.ToString(): 0, last.Id.ToString(): 0, peer.Id.ToString(): 6}, next,
		"and every call it served or had made ends, after what was sent of it")
}

// TEST25163: a host that joins before its first look at what is installed has
// ended says so, and says that it has looked with its first roster, an empty one
// too.
func Test25163_a_host_says_whether_it_has_looked(t *testing.T) {
	host := NewAwaitingCartridgeHost()
	assert.False(t, host.Announcement().Discovered)
	host.TakeRoster(Roster{})
	assert.True(t, host.Announcement().Discovered)
	assert.True(t, newTestHost().Announcement().Discovered, "one given its cartridges by its builder waits for no look")
}

// namedPolicy refuses the cartridges it names.
type namedPolicy struct {
	OpenPolicy
	quarantined, disabled, held, unlisted string
}

func (p namedPolicy) Quarantined(c *FoundCartridge, _ string) *string {
	return said(c.Id == p.quarantined, "it brought its host down")
}
func (p namedPolicy) Disabled(c *FoundCartridge) *string { return said(c.Id == p.disabled, "disabled") }
func (p namedPolicy) Listing(c *FoundCartridge) Listing {
	switch c.Id {
	case p.held:
		return NoAnswer("its registry has not been asked yet")
	case p.unlisted:
		return NotListed("its registry does not list it")
	}
	return Listed()
}

// TEST25164: discovery starts only what nothing refuses or holds back, and never
// one that has greeted with these bytes; a copy of an installed cartridge under
// a folder of another name is refused, and the one it is a copy of runs.
func Test25164_discovery_starts_only_what_may_be_used_and_has_not_greeted(t *testing.T) {
	root := t.TempDir()
	tree := filepath.Join(root, "dev", fmt.Sprintf("v%d", CartridgeRegistryVersion), "nightly")
	place := func(folder, id string) string {
		dir := filepath.Join(tree, folder, "1.0.0")
		placeStandIn(t, dir, "# "+id, "serves")
		declared := strings.Replace(devCartridgeJSON("nightly", 1), `"name":"cart"`, fmt.Sprintf(`"name":%q`, id), 1)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "cartridge.json"), []byte(declared), 0o644))
		return dir
	}
	dirs := map[string]string{}
	for _, id := range []string{"runs", "quarantined", "disabled", "held", "unlisted"} {
		dirs[id] = place(id, id)
	}
	copied := filepath.Join(tree, "copy-of-runs", "1.0.0")
	copyCartridge(t, dirs["runs"], copied)

	policy := namedPolicy{quarantined: "quarantined", disabled: "disabled", held: "held", unlisted: "unlisted"}
	greetings := NewGreetings()
	look := func(policy DiscoveryPolicy) map[string]DiscoveredCartridge {
		found, err := DiscoverCartridges(root, nightlyDevIdentity(), policy, greetings)
		require.NoError(t, err)
		byFolder := make(map[string]DiscoveredCartridge)
		for _, cartridge := range found {
			byFolder[filepath.Base(filepath.Dir(cartridge.VersionDir))] = cartridge
		}
		return byFolder
	}
	found := look(policy)
	assert.Equal(t, DiscoveredCartridgeDirectory, found["runs"].Kind, "%+v", found["runs"].Error)
	assert.Equal(t, hashOf(dirs["runs"]), found["runs"].Sha256)
	for folder, kind := range map[string]CartridgeAttachmentErrorKind{
		"quarantined": CartridgeAttachmentErrorKindQuarantined, "disabled": CartridgeAttachmentErrorKindDisabled,
		"held": CartridgeAttachmentErrorKindRegistryUnverified, "unlisted": CartridgeAttachmentErrorKindNotListed,
		"copy-of-runs": CartridgeAttachmentErrorKindDuplicate,
	} {
		require.NotNil(t, found[folder].Error, folder)
		assert.Equal(t, kind, found[folder].Error.Kind, folder)
		assert.Zero(t, timesStarted(filepath.Join(tree, folder, "1.0.0")), "%s is never started", folder)
	}
	assert.Contains(t, found["copy-of-runs"].Error.Message, dirs["runs"])
	assert.Contains(t, found["copy-of-runs"].Error.Message, copied)
	assert.Equal(t, 1, timesStarted(dirs["runs"]))

	// Looked at again: the one that has greeted is not started, and is known by
	// what it said also when it may no longer be used.
	assert.Equal(t, DiscoveredCartridgeDirectory, look(policy)["runs"].Kind)
	policy.disabled = "runs"
	found = look(policy)
	assert.Equal(t, []string{standard.CapIdentity}, found["runs"].DeclaredCaps)
	assert.Equal(t, DiscoveredCartridgeDirectory, found["disabled"].Kind, "and one enabled again is greeted")
	assert.Equal(t, 1, timesStarted(dirs["runs"]))

	// Other bytes are another cartridge, which has not greeted.
	require.NoError(t, os.RemoveAll(filepath.Dir(copied)))
	placeStandIn(t, dirs["runs"], "# changed", "serves")
	assert.Equal(t, DiscoveredCartridgeDirectory, look(namedPolicy{})["runs"].Kind)
	assert.Equal(t, 2, timesStarted(dirs["runs"]))
}

// copyCartridge puts the same bytes in another folder.
func copyCartridge(t *testing.T, from, to string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(to, 0o755))
	for _, file := range []string{"cart", "cartridge.json"} {
		bytes, err := os.ReadFile(filepath.Join(from, file))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(to, file), bytes, 0o755))
	}
}

// placeVersion puts a cartridge that answers in a folder, its cartridge.json
// saying id and version whatever the folder is called.
func placeVersion(t *testing.T, tree, folder, versionFolder, id, version string) string {
	t.Helper()
	dir := filepath.Join(tree, folder, versionFolder)
	placeStandIn(t, dir, "# "+id+version, "serves")
	declared := strings.Replace(devCartridgeJSON("nightly", 1), `"name":"cart","version":"1.0.0"`,
		fmt.Sprintf(`"name":%q,"version":%q`, id, version), 1)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "cartridge.json"), []byte(declared), 0o644))
	return dir
}

// TEST25138: a folder whose name or version is not what its cartridge.json says
// is misplaced and its cartridge never started; the case of the name does not
// count, and where it is a copy of an installed one, that is what is said.
func Test25138_a_folder_that_is_not_what_its_record_says_is_misplaced(t *testing.T) {
	root := t.TempDir()
	tree := filepath.Join(root, "dev", fmt.Sprintf("v%d", CartridgeRegistryVersion), "nightly")
	placeVersion(t, tree, "Cased", "1.0.0", "cased", "1.0.0")
	sound := placeVersion(t, tree, "sound", "1.0.0", "sound", "1.0.0")
	dirs := map[string]string{
		"renamed": placeVersion(t, tree, "renamed", "1.0.0", "other", "1.0.0"),
		"moved":   placeVersion(t, tree, "moved", "2.0.0", "moved", "1.0.0"),
		"copy":    filepath.Join(tree, "copy", "1.0.0"),
	}
	copyCartridge(t, sound, dirs["copy"])
	found, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	by := make(map[string]DiscoveredCartridge)
	for _, cartridge := range found {
		by[filepath.Base(filepath.Dir(cartridge.VersionDir))] = cartridge
	}
	require.Len(t, by, 5)
	for _, folder := range []string{"Cased", "sound"} {
		assert.Equal(t, DiscoveredCartridgeDirectory, by[folder].Kind, "%s: %+v", folder, by[folder].Error)
	}
	for folder, kind := range map[string]CartridgeAttachmentErrorKind{
		"renamed": CartridgeAttachmentErrorKindMisplaced, "moved": CartridgeAttachmentErrorKindMisplaced,
		"copy": CartridgeAttachmentErrorKindDuplicate,
	} {
		if assert.NotNil(t, by[folder].Error, folder) {
			assert.Equal(t, kind, by[folder].Error.Kind, folder)
			assert.Contains(t, by[folder].Error.Message, dirs[folder])
		}
		assert.Zero(t, timesStarted(dirs[folder]), "%s is never started", folder)
	}
}

// TEST25139: a version folder with no cartridge.json is no installed version: the
// one beside it goes on running while an installer writes the new one, in a
// registry's folder as in dev's, and the new one is taken once its record is
// there. Where there is no other, the cartridge is refused, its record missing.
func Test25139_a_version_being_written_does_not_cost_the_one_that_works(t *testing.T) {
	for _, slug := range []string{"dev", testCartridgesSlug} {
		root := t.TempDir()
		tree := filepath.Join(root, slug, fmt.Sprintf("v%d", CartridgeRegistryVersion), "nightly")
		place := func(version string) {
			dir := placeVersion(t, tree, "cart", version, "cart", version)
			if slug != "dev" {
				declared := strings.Replace(registryCartridgeJSON(testCartridgesAnchor, "nightly", 1), "1.0.0", version, 1)
				require.NoError(t, os.WriteFile(filepath.Join(dir, "cartridge.json"), []byte(declared), 0o644))
			}
		}
		if slug != "dev" {
			storeTestCharter(t, root, slug, cartridgesCharter(testCartridgesAnchor, slug))
		}
		greetings := NewGreetings()
		look := func() DiscoveredCartridge {
			found, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, greetings)
			require.NoError(t, err)
			require.Len(t, found, 1)
			return found[0]
		}
		writing := filepath.Join(tree, "cart", "2.0.0")
		placeStandIn(t, writing, "# being written", "serves")
		alone := look()
		require.NotNil(t, alone.Error, slug)
		assert.Equal(t, CartridgeAttachmentErrorKindManifestInvalid, alone.Error.Kind, slug)
		assert.Contains(t, alone.Error.Message, "is missing")
		assert.Contains(t, alone.Error.Message, writing)

		place("1.0.0")
		works := look()
		assert.Equal(t, DiscoveredCartridgeDirectory, works.Kind, "%s: %+v", slug, works.Error)
		assert.Equal(t, "1.0.0", works.Version, slug)
		assert.Zero(t, timesStarted(writing))

		place("2.0.0")
		written := look()
		assert.Equal(t, DiscoveredCartridgeDirectory, written.Kind, "%s: %+v", slug, written.Error)
		assert.Equal(t, "2.0.0", written.Version, slug)
	}
}

// TEST25168: a script cartridge greets and runs under the interpreter its
// install recorded, and not the one its extension names. Installed again with
// the same bytes and another interpreter, it greets again, a process it has goes
// on, and its next start is under the new one.
func Test25168_a_cartridge_runs_under_the_interpreter_its_install_recorded(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "dev", fmt.Sprintf("v%d", CartridgeRegistryVersion), "nightly", "cart", "1.0.0")
	placeStandIn(t, dir, "", "serves")
	// A shell script under a Python name: python3 cannot run it.
	require.NoError(t, os.Rename(filepath.Join(dir, "cart"), filepath.Join(dir, "cart.py")))
	interpreter := func(name string) string {
		path := filepath.Join(root, name)
		require.NoError(t, os.WriteFile(path, []byte(fmt.Sprintf("#!/bin/sh\necho started >> '%s.starts'\nexec /bin/sh \"$@\"\n", path)), 0o755))
		return path
	}
	first, second := interpreter("first"), interpreter("second")
	greetings := NewGreetings()
	install := func(interpreter string) Roster {
		declared := strings.Replace(devCartridgeJSON("nightly", 1), `"entry":"cart"`, fmt.Sprintf(`"entry":"cart.py","interpreter":%q`, interpreter), 1)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "cartridge.json"), []byte(declared), 0o644))
		found, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, greetings)
		require.NoError(t, err)
		roster := RosterOf(found)
		require.Len(t, roster.Attached, 1, "%+v", roster.Refused)
		return roster
	}
	started := func() [2]int { return [2]int{timesStarted(first), timesStarted(second)} }

	roster := install(first)
	spec := roster.Attached[0]
	assert.Equal(t, [2]int{1, 0}, started(), "it greets")
	install(first)
	assert.Equal(t, [2]int{1, 0}, started(), "and its greeting is remembered")

	host := newTestHost()
	host.TakeRoster(roster)
	relay := runHost(t, host)
	answers := func() {
		t.Helper()
		relay.call(t, spec.Address())
		end := relay.ends(t, 10*time.Second)
		require.Equal(t, FrameTypeEnd, end.FrameType, end.ErrorMessage())
	}
	answers()
	assert.Equal(t, [2]int{2, 0}, started(), "its host starts it")

	again := install(second)
	require.Equal(t, spec.Sha256, again.Attached[0].Sha256, "the same bytes")
	assert.Equal(t, [2]int{2, 1}, started(), "it greets under the new one")
	relay.handle.SyncRoster(again)
	answers()
	assert.Equal(t, [2]int{2, 1}, started(), "the process it has goes on")

	for _, next := range []Roster{{Refused: []InstalledCartridgeRecord{refusedAs(spec, CartridgeAttachmentErrorKindDisabled)}}, again} {
		relay.handle.SyncRoster(next)
		require.Eventually(t, func() bool {
			return (host.Announcement().InstalledCartridges[0].AttachmentError == nil) == (len(next.Refused) == 0)
		}, 5*time.Second, time.Millisecond, "the host takes the roster")
	}
	answers()
	assert.Equal(t, [2]int{2, 2}, started(), "and it is started under the new one")
}

// TEST25169: the calls a running cartridge serves, and those it had made, end
// CARTRIDGE_RETIRED when its host stops it because it may no longer be used: one
// disabled at once, one refused otherwise or gone when its time to finish is
// over.
func Test25169_the_calls_of_a_cartridge_its_host_stops_end_as_retired(t *testing.T) {
	for why, next := range map[string]func(spec RegisteredDirSpec) Roster{
		"refused as disabled": func(spec RegisteredDirSpec) Roster {
			return Roster{Refused: []InstalledCartridgeRecord{refusedAs(spec, CartridgeAttachmentErrorKindDisabled)}}
		},
		"refused as not_listed": func(spec RegisteredDirSpec) Roster {
			return Roster{Refused: []InstalledCartridgeRecord{refusedAs(spec, CartridgeAttachmentErrorKindNotListed)}}
		},
		"no longer in the host's desired roster": func(RegisteredDirSpec) Roster { return Roster{} },
	} {
		host, spec, out := rosterFixture(t)
		served := callTo(t, host, 0, out)
		made := NewReq(NewMessageIdRandom(), "cap:peer", nil, "text/plain")
		host.handleCartridgeFrame(0, made, out)
		drainFrames(out)

		host.syncRoster(next(spec), out)
		_, errs := lastAnnounced(t, out)
		if why != "refused as disabled" {
			assert.Empty(t, errs, "%s: it is given time to finish", why)
			host.mu.Lock()
			host.expireDrainsLocked(time.Now().Add(retireDrainTimeout), out)
			host.mu.Unlock()
			_, errs = lastAnnounced(t, out)
		}
		assert.False(t, host.cartridges[0].running(), why)
		ended := make(map[string]string)
		for _, err := range errs {
			ended[err.Id.ToString()] = err.ErrorCode()
			class, unnamed := err.AttributionClass()
			assert.NoError(t, unnamed)
			assert.Equal(t, AttributionClassEnvironment, class, why)
			assert.Contains(t, err.ErrorMessage(), why)
			assert.Contains(t, err.ErrorMessage(), spec.EntryPoint)
		}
		assert.Equal(t, map[string]string{served.Id.ToString(): "CARTRIDGE_RETIRED", made.Id.ToString(): "CARTRIDGE_RETIRED"}, ended, why)
	}
}

// TEST25130: discovery gives the cartridges in the order of their folders,
// whatever order they were installed in and whichever greets first: a host
// attaches them in this order, and is asked through the first.
func Test25130_discovery_gives_the_cartridges_in_the_order_of_their_folders(t *testing.T) {
	root := t.TempDir()
	tree := filepath.Join(root, "dev", fmt.Sprintf("v%d", CartridgeRegistryVersion), "nightly")
	for _, id := range []string{"delta", "bravo", "echo", "alpha", "charlie"} {
		dir := placeVersion(t, tree, id, "1.0.0", id, "1.0.0")
		if id == "alpha" {
			placeStandIn(t, dir, "sleep 0.5", "serves")
		}
		if id == "bravo" {
			require.NoError(t, os.WriteFile(filepath.Join(dir, "cartridge.json"), []byte("{"), 0o644))
		}
	}
	found, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	var order, attached []string
	for _, cartridge := range found {
		order = append(order, cartridge.Id)
	}
	for _, spec := range RosterOf(found).Attached {
		attached = append(attached, spec.Id)
	}
	assert.Equal(t, []string{"alpha", "bravo", "charlie", "delta", "echo"}, order)
	assert.Equal(t, []string{"alpha", "charlie", "delta", "echo"}, attached)
}

// TEST25132: no greeting and no start waits longer than its time for a cartridge,
// whatever it does: one that heeds no request to end, and one that left a process
// running that holds its output, its error output or both, whether it hangs, fails
// or greets. What it wrote by then is quoted, and what it left in its process group
// ends with it.
func Test25132_what_a_cartridge_leaves_running_holds_nothing_up(t *testing.T) {
	limit := time.Second
	child := filepath.Join(t.TempDir(), "child")
	inGroup := func(holds string) string { return "sleep 30 " + holds + "</dev/null &\necho $! > '" + child + "'\n" }
	for _, c := range []struct {
		does    string
		hangs   bool
		greeted bool
	}{
		{does: "trap '' TERM INT HUP\nwhile :; do sleep 1; done", hangs: true},
		{does: escapes + " sleep 30 </dev/null &\nexec sleep 30", hangs: true},
		{does: escapes + " sleep 30 >/dev/null </dev/null &\nexec sleep 30", hangs: true},
		{does: escapes + " sleep 30 2>/dev/null </dev/null &\nexec sleep 30", hangs: true},
		{does: escapes + " sleep 30 >/dev/null </dev/null &\nexit 3"},
		{does: escapes + " sleep 30 >/dev/null </dev/null &", greeted: true},
	} {
		// What is left in the group holds its output too, where it hangs.
		before := inGroup(">/dev/null ") + c.does
		if c.hangs {
			before = inGroup("") + c.does
		}
		if !c.greeted {
			before = "echo it is broken >&2\n" + before
		}
		entry := standInSpec(t, "leaving", before, "serves").EntryPoint

		began := time.Now()
		capGroups, err := probeWithin(entry, "", limit)
		assert.Less(t, time.Since(began), 5*limit, "a greeting: %s", c.does)
		requireEnded(t, child)
		if c.greeted {
			assert.NoError(t, err)
			assert.NotEmpty(t, capGroups)
			continue
		}
		require.Error(t, err)
		assert.Contains(t, err.Error(), "it is broken", c.does)
		assert.NotContains(t, err.Error(), filepath.Dir(entry), "the same bytes in another folder share the words")
		assert.Equal(t, c.hangs, strings.Contains(err.Error(), "did not greet its host within 1 s, so it was stopped"), "%s: %v", c.does, err)
		if !c.hangs {
			continue
		}

		began = time.Now()
		outcome := startWithin(startSpec{path: entry}, &cartridgeStart{}, limit)
		assert.Less(t, time.Since(began), 15*limit, "a start: %s", c.does)
		require.NotNil(t, outcome.refused, c.does)
		assert.Equal(t, CartridgeAttachmentErrorKindHandshakeFailed, outcome.refused.Kind)
		assert.Contains(t, outcome.refused.Message, "it is broken", c.does)
		requireEnded(t, child)
	}
}
