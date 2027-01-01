package bifaci

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/machinefabric/capdag-go/standard"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What a host makes of what is installed, with cartridges that are processes: a
// folder, InstalledCartridges that keeps it decided, and a running host.

type installedHost struct {
	*relayedHost
	t         *testing.T
	host      *CartridgeHost
	tree      string
	installed *InstalledCartridges
}

// hostOfInstalled is a running host of the cartridges installed in root, which have
// limit to greet. It has not looked yet.
func hostOfInstalled(t *testing.T, root string, policy DiscoveryPolicy, greetings *Greetings, limit time.Duration) *installedHost {
	t.Helper()
	host := NewAwaitingCartridgeHost()
	host.SetPolicy(HostPolicy{Network: NetworkPolicyFull})
	relayed := runHost(t, host)
	installed := installedWithin(root, nightlyDevIdentity(), policy, greetings, relayed.handle, limit)
	t.Cleanup(installed.Close)
	return &installedHost{
		relayedHost: relayed, t: t, host: host, installed: installed,
		tree: filepath.Join(root, "dev", fmt.Sprintf("v%d", CartridgeRegistryVersion), "nightly"),
	}
}

// place installs version of the cartridge id, which runs before and then serves.
func (h *installedHost) place(id, version, before string) string {
	h.t.Helper()
	dir := placeVersion(h.t, h.tree, id, version, id, version)
	placeStandIn(h.t, dir, before, "serves")
	return dir
}

// looks has the host look, which waits for no cartridge.
func (h *installedHost) looks(look func() error) {
	h.t.Helper()
	began := time.Now()
	require.NoError(h.t, look())
	assert.Less(h.t, time.Since(began), time.Second, "a look waits for no cartridge")
}

// stands is what the host announces of each cartridge: its version, and the kind of
// its error, or "attached".
func (h *installedHost) stands() map[string]string {
	stands := make(map[string]string)
	for _, record := range h.host.Announcement().InstalledCartridges {
		standing := "attached"
		if record.AttachmentError != nil {
			standing = string(record.AttachmentError.Kind)
		}
		if _, twice := stands[record.Id]; twice {
			standing = "twice"
		}
		stands[record.Id] = record.Version + " " + standing
	}
	return stands
}

func (h *installedHost) comesTo(within time.Duration, want map[string]string) {
	h.t.Helper()
	deadline := time.Now().Add(within)
	for !assert.ObjectsAreEqual(want, h.stands()) {
		if time.Now().After(deadline) {
			require.Equal(h.t, want, h.stands())
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// addressIn is the address of the cartridge in a version folder.
func addressIn(dir string) CartridgeAddress {
	return CartridgeAddress{Id: filepath.Base(filepath.Dir(dir)), Channel: CartridgeChannelNightly, Version: filepath.Base(dir), Sha256: hashOf(dir)}
}

func (h *installedHost) answers(target CartridgeAddress) *Frame {
	h.t.Helper()
	called := h.call(h.t, target)
	end := h.ends(h.t, 10*time.Second)
	require.True(h.t, end.Id.Equals(called))
	return end
}

func (h *installedHost) serves(target CartridgeAddress) {
	h.t.Helper()
	end := h.answers(target)
	require.Equal(h.t, FrameTypeEnd, end.FrameType, end.ErrorMessage())
}

// TEST25901: a cartridge that never greets holds back itself alone. The sound ones
// are attached as soon as they have greeted, at the first look and at a later one;
// it is held back and then refused, and no later look starts it. A person's Refresh
// does, and it stays refused meanwhile; so does enabling it.
func Test25901_a_cartridge_that_never_greets_holds_back_itself_alone(t *testing.T) {
	policy := &namedPolicy{}
	h := hostOfInstalled(t, t.TempDir(), policy, NewGreetings(), 1500*time.Millisecond)
	assert.False(t, h.host.Announcement().Discovered)
	silent := h.place("silent", "1.0.0", "exec sleep 30")
	h.place("sound", "1.0.0", "")
	h.looks(h.installed.Look)
	h.comesTo(time.Second, map[string]string{"sound": "1.0.0 attached", "silent": "1.0.0 awaits_greeting"})

	h.place("later", "1.0.0", "")
	h.looks(h.installed.Look)
	h.comesTo(time.Second, map[string]string{"sound": "1.0.0 attached", "silent": "1.0.0 awaits_greeting", "later": "1.0.0 attached"})
	assert.Equal(t, 1, timesStarted(silent), "one under way is not started a second time")

	refused := map[string]string{"sound": "1.0.0 attached", "silent": "1.0.0 handshake_failed", "later": "1.0.0 attached"}
	h.comesTo(5*time.Second, refused)
	h.looks(h.installed.Look)
	assert.Equal(t, refused, h.stands())
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, 1, timesStarted(silent), "no later look starts it")

	h.looks(h.installed.Refresh)
	require.Eventually(t, func() bool { return timesStarted(silent) == 2 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, refused, h.stands(), "it stays refused while it is tried again")

	h.place("silent", "1.0.0", "") // other bytes
	h.looks(h.installed.Look)
	h.comesTo(time.Second, map[string]string{"sound": "1.0.0 attached", "silent": "1.0.0 attached", "later": "1.0.0 attached"})

	broken := h.place("broken", "1.0.0", "exit 3")
	h.looks(h.installed.Look)
	require.Eventually(t, func() bool { return h.stands()["broken"] == "1.0.0 handshake_failed" }, 5*time.Second, time.Millisecond)
	policy.disabled = "broken"
	h.looks(func() error { h.installed.PolicyChanged(); return nil })
	require.Eventually(t, func() bool { return h.stands()["broken"] == "1.0.0 disabled" }, 5*time.Second, time.Millisecond)
	policy.disabled = ""
	h.looks(func() error { h.installed.PolicyChanged(); return nil })
	require.Eventually(t, func() bool { return timesStarted(broken) == 2 }, 5*time.Second, time.Millisecond, "one that is enabled is tried again")
}

// TEST25902: an update that is slow to greet, or never does, takes nothing away:
// the version before is called until the update is decided.
func Test25902_the_version_before_is_called_until_its_update_is_decided(t *testing.T) {
	h := hostOfInstalled(t, t.TempDir(), OpenPolicy{}, NewGreetings(), 2*time.Second)
	first := addressIn(h.place("cart", "1.0.0", ""))
	h.looks(h.installed.Look)
	h.comesTo(time.Second, map[string]string{"cart": "1.0.0 attached"})

	second := addressIn(h.place("cart", "2.0.0", "sleep 1"))
	h.looks(h.installed.Look)
	h.serves(first) // started now, its files being there
	assert.Equal(t, map[string]string{"cart": "1.0.0 attached"}, h.stands())
	h.comesTo(5*time.Second, map[string]string{"cart": "2.0.0 attached"})
	h.serves(second)

	h.place("cart", "3.0.0", "exec sleep 30")
	h.looks(h.installed.Look)
	h.serves(second)
	assert.Equal(t, map[string]string{"cart": "2.0.0 attached"}, h.stands())
	h.comesTo(5*time.Second, map[string]string{"cart": "3.0.0 handshake_failed"})
}

// TEST25903: an update whose former has no files left, its folder gone or holding
// other bytes. A process the former has serves on; once it has ended, a call is told
// that it is being replaced, and the new bytes are not started under its name. With
// no process to begin with, the update is held back at once.
func Test25903_nothing_is_started_from_a_folder_that_holds_other_files(t *testing.T) {
	for name, update := range map[string]func(h *installedHost, former string) (updated string){
		"other bytes": func(h *installedHost, former string) string { return h.place("cart", "1.0.0", "exec sleep 30") },
		"gone": func(h *installedHost, former string) string {
			require.NoError(h.t, os.RemoveAll(former))
			return h.place("cart", "2.0.0", "exec sleep 30")
		},
	} {
		for _, runs := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, a process %v", name, runs), func(t *testing.T) {
				h := hostOfInstalled(t, t.TempDir(), OpenPolicy{}, NewGreetings(), 20*time.Second)
				dir := h.place("cart", "1.0.0", "")
				former := addressIn(dir)
				h.looks(h.installed.Look)
				h.comesTo(time.Second, map[string]string{"cart": "1.0.0 attached"})
				if runs {
					h.serves(former)
				}
				started := timesStarted(dir)
				updated := update(h, dir)
				h.looks(h.installed.Look)
				if !runs {
					h.comesTo(time.Second, map[string]string{"cart": filepath.Base(updated) + " awaits_greeting"})
					return
				}
				h.serves(former)
				assert.Equal(t, map[string]string{"cart": "1.0.0 attached"}, h.stands())

				h.host.mu.Lock()
				endCartridge(h.host.cartridges[0].process.cmd.Process)
				h.host.mu.Unlock()
				require.Eventually(t, func() bool { return !h.handle.Runs(former) }, 5*time.Second, time.Millisecond)
				told := h.answers(former)
				assert.Equal(t, "CARTRIDGE_UNAVAILABLE", told.ErrorCode())
				class, unnamed := told.AttributionClass()
				assert.NoError(t, unnamed)
				assert.Equal(t, AttributionClassEnvironment, class)
				assert.Equal(t, "cart 1.0.0 is being replaced by an update. Try again in a moment.", told.ErrorMessage())
				if updated == dir {
					started++ // by its greeting
				}
				assert.Equal(t, started, timesStarted(dir), "nothing is started under the former's name")
			})
		}
	}
}

// TEST25904: what a cartridge said is kept over a restart of its host: it is
// attached without being started, and one that is disabled is named for what it
// can do. One that did not greet is tried again. The file is the one every language
// writes; one that cannot be read is begun anew.
func Test25904_a_known_cartridge_is_attached_after_a_restart_without_a_process(t *testing.T) {
	root, data := t.TempDir(), filepath.Join(t.TempDir(), "data")
	starts := func(policy DiscoveryPolicy, want map[string]string) *installedHost {
		h := hostOfInstalled(t, root, policy, GreetingsKeptIn(data), 5*time.Second)
		h.installed.greetings.ForgetFailures()
		if _, err := os.Stat(h.tree); err != nil {
			h.place("sound", "1.0.0", "")
			h.place("disabled", "1.0.0", "")
			h.place("broken", "1.0.0", "exit 3")
		}
		h.looks(h.installed.Look)
		h.comesTo(5*time.Second, want)
		return h
	}
	all := map[string]string{"sound": "1.0.0 attached", "disabled": "1.0.0 attached", "broken": "1.0.0 handshake_failed"}
	h := starts(OpenPolicy{}, all)
	h.installed.Close()
	dir := func(id string) string { return filepath.Join(h.tree, id, "1.0.0") }

	h = starts(namedPolicy{disabled: "disabled"}, map[string]string{"sound": "1.0.0 attached", "disabled": "1.0.0 disabled", "broken": "1.0.0 handshake_failed"})
	for _, record := range h.host.Announcement().InstalledCartridges {
		if record.Id == "disabled" {
			assert.Equal(t, []string{standard.CapIdentity}, record.DeclaredCaps)
		}
	}
	assert.Equal(t, []int{1, 1, 2}, []int{timesStarted(dir("sound")), timesStarted(dir("disabled")), timesStarted(dir("broken"))})
	h.installed.Close()

	// Written by a host of another language.
	require.NoError(t, os.WriteFile(filepath.Join(data, GreetingsFile), []byte(fmt.Sprintf(`{"format": 1, "greetings": [
		{"sha256": "%s", "entry": "cart", "interpreter": null, "greeted": {"cap_groups": [
			{"name": "default", "caps": [{"urn": "cap:effect=none", "title": "Identity", "aliases": ["identity"], "args": []}], "adapter_urns": []}]}},
		{"sha256": "%s", "entry": "cart", "interpreter": null, "failed": {"message": "it said nothing", "at_unix_seconds": 7}},
		{"sha256": "gone", "entry": "cart", "interpreter": "/usr/bin/python3", "failed": {"message": "it said nothing", "at_unix_seconds": 7}}]}`,
		hashOf(dir("sound")), hashOf(dir("broken")))), 0o644))
	kept := GreetingsKeptIn(data)
	found, err := DiscoverCartridges(root, nightlyDevIdentity(), namedPolicy{disabled: "disabled"}, kept)
	require.NoError(t, err)
	require.Len(t, found, 3)
	assert.Equal(t, CartridgeAttachmentError{Kind: CartridgeAttachmentErrorKindHandshakeFailed, Message: "it said nothing", DetectedAtUnixSeconds: 7}, *found[0].Error, "a command keeps why")
	assert.Equal(t, 2, timesStarted(dir("broken")))
	assert.Equal(t, 1, timesStarted(dir("sound")))
	assert.Len(t, GreetingsKeptIn(data).kept, 2, "what is not installed any more is dropped")

	for _, unreadable := range []string{"{", `{"format": 2, "greetings": []}`, `{"format": 1, "greetings": [{"sha256": "a", "entry": "b", "interpreter": null}]}`} {
		require.NoError(t, os.WriteFile(filepath.Join(data, GreetingsFile), []byte(unreadable), 0o644))
		assert.Empty(t, GreetingsKeptIn(data).kept, unreadable)
	}
	h = starts(OpenPolicy{}, all)
	assert.Equal(t, 2, timesStarted(dir("sound")))
	assert.Len(t, GreetingsKeptIn(data).kept, 3, "and is whole again")
}
