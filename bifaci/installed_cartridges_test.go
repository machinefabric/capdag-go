package bifaci

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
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
	installed := installedWithin(root, nightlyDevIdentity(), policy, greetings, relayed.handle, pace*limit)
	t.Cleanup(installed.Close)
	return &installedHost{
		relayedHost: relayed, t: t, host: host, installed: installed,
		tree: filepath.Join(root, "dev", fmt.Sprintf("v%d", CartridgeRegistryVersion), "nightly"),
	}
}

// place installs version of the cartridge id, which takes steps and then serves.
func (h *installedHost) place(id, version, steps string) string {
	h.t.Helper()
	dir := placeVersion(h.t, h.tree, id, version, id, version)
	placeStandIn(h.t, dir, steps, "serves")
	return dir
}

// looks has the host look, which waits for no cartridge.
func (h *installedHost) looks(look func() error) {
	h.t.Helper()
	began := time.Now()
	require.NoError(h.t, look())
	assert.Less(h.t, time.Since(began), pace*time.Second, "a look waits for no cartridge")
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
	deadline := time.Now().Add(pace * within)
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
	end := h.ends(h.t, 10*pace*time.Second)
	require.True(h.t, end.Id.Equals(called))
	return end
}

func (h *installedHost) serves(target CartridgeAddress) {
	h.t.Helper()
	end := h.answers(target)
	require.Equal(h.t, FrameTypeEnd, end.FrameType, end.ErrorMessage())
}

// changingPolicy is a policy whose owner disables and enables a cartridge, and whose
// registry stops listing one and lists it again, while the host runs.
type changingPolicy struct {
	OpenPolicy
	mu                 sync.Mutex
	disabled, unlisted string
}

func (p *changingPolicy) disable(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.disabled = id
}

func (p *changingPolicy) unlist(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.unlisted = id
}

func (p *changingPolicy) Disabled(cartridge *FoundCartridge) *string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return namedPolicy{disabled: p.disabled}.Disabled(cartridge)
}

func (p *changingPolicy) Listing(cartridge *FoundCartridge) Listing {
	p.mu.Lock()
	defer p.mu.Unlock()
	return namedPolicy{unlisted: p.unlisted}.Listing(cartridge)
}

// TEST25256: a cartridge that never greets holds back itself alone. The sound ones
// are attached as soon as they have greeted, at the first look and at a later one;
// it is held back and then refused, and no later look starts it. A person's Refresh
// does, and it stays refused meanwhile; so does enabling it.
func Test25256_a_cartridge_that_never_greets_holds_back_itself_alone(t *testing.T) {
	policy := &changingPolicy{}
	h := hostOfInstalled(t, t.TempDir(), policy, NewGreetings(), 1500*time.Millisecond)
	assert.False(t, h.host.Announcement().Discovered)
	silent := h.place("silent", "1.0.0", "hang")
	h.place("sound", "1.0.0", "")
	h.looks(h.installed.Look)
	h.comesTo(time.Second, map[string]string{"sound": "1.0.0 attached", "silent": "1.0.0 awaits_greeting"})

	told := h.answers(addressIn(silent))
	assert.Equal(t, "CARTRIDGE_UNAVAILABLE", told.ErrorCode())
	assert.Equal(t, "It is being started for the first time, to see what it can do.", told.ErrorMessage())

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
	require.Eventually(t, func() bool { return timesStarted(silent) == 2 }, 5*pace*time.Second, time.Millisecond)
	assert.Equal(t, refused, h.stands(), "it stays refused while it is tried again")

	h.place("silent", "1.0.0", "") // other bytes
	h.looks(h.installed.Look)
	h.comesTo(time.Second, map[string]string{"sound": "1.0.0 attached", "silent": "1.0.0 attached", "later": "1.0.0 attached"})

	broken := h.place("broken", "1.0.0", "exit 3")
	h.looks(h.installed.Look)
	require.Eventually(t, func() bool { return h.stands()["broken"] == "1.0.0 handshake_failed" }, 5*pace*time.Second, time.Millisecond)
	policy.disable("broken")
	h.looks(func() error { h.installed.PolicyChanged(); return nil })
	require.Eventually(t, func() bool { return h.stands()["broken"] == "1.0.0 disabled" }, 5*pace*time.Second, time.Millisecond)
	policy.disable("")
	h.looks(func() error { h.installed.PolicyChanged(); return nil })
	require.Eventually(t, func() bool { return timesStarted(broken) == 2 }, 5*pace*time.Second, time.Millisecond, "one that is enabled is tried again")
}

// TEST25333: a cartridge that greeted once and could not be started for a call stays
// refused, with why, whatever its host looks at: a later look, another cartridge's
// greeting, another refusal and its end. Only a person's word tries it again, and
// that starts it at once, with no call: Refresh every such cartridge, enabling one
// that one. One that is refused for another reason at that moment is not started.
// Until that start has ended it stays refused and its calls are kept; then
// it is used, or refused anew.
func Test25333_a_failed_start_is_said_until_a_person_has_it_tried_again(t *testing.T) {
	policy := &changingPolicy{}
	h := hostOfInstalled(t, t.TempDir(), policy, NewGreetings(), 10*time.Second)
	gates := t.TempDir()
	works, goes := filepath.Join(gates, "works"), filepath.Join(gates, "goes")
	open := func(gate string) { require.NoError(t, os.WriteFile(gate, nil, 0o644)) }
	shut := func(gate string) { require.NoError(t, os.Remove(gate)) }
	open(works)
	open(goes)
	steps := fmt.Sprintf("need %s\nawait %s", works, goes)
	cart, other := h.place("cart", "1.0.0", steps), h.place("other", "1.0.0", steps)
	h.looks(h.installed.Look)
	h.comesTo(5*time.Second, map[string]string{"cart": "1.0.0 attached", "other": "1.0.0 attached"})

	shut(works)
	why := func(id string) string {
		for _, record := range h.host.Announcement().InstalledCartridges {
			if record.Id == id && record.AttachmentError != nil {
				return record.AttachmentError.Message
			}
		}
		return ""
	}
	for _, dir := range []string{cart, other} {
		told := h.answers(addressIn(dir))
		require.Equal(t, "CARTRIDGE_UNAVAILABLE", told.ErrorCode())
		require.Contains(t, told.ErrorMessage(), "ended while starting (exit code 3)")
	}
	said := why("cart")
	require.Contains(t, said, "ended while starting (exit code 3)")
	started := func(times, otherTimes int, when string) {
		t.Helper()
		assert.Equal(t, []int{times, otherTimes}, []int{timesStarted(cart), timesStarted(other)}, when)
	}
	staysRefused := func(when string) {
		t.Helper()
		assert.Equal(t, "1.0.0 handshake_failed", h.stands()["cart"], when)
		assert.Equal(t, said, why("cart"), when)
		told := h.answers(addressIn(cart))
		assert.Equal(t, "CARTRIDGE_UNAVAILABLE", told.ErrorCode(), when)
		assert.Equal(t, said, told.ErrorMessage(), when)
		started(2, 2, when)
	}

	open(works) // it would start now
	h.looks(h.installed.Look)
	staysRefused("a later look")
	h.place("beside", "1.0.0", "")
	h.looks(h.installed.Look)
	require.Eventually(t, func() bool { return h.stands()["beside"] == "1.0.0 attached" }, 5*pace*time.Second, time.Millisecond)
	staysRefused("the end of another's greeting")
	changed := func() error { h.installed.PolicyChanged(); return nil }
	policy.unlist("cart")
	h.looks(changed)
	require.Eventually(t, func() bool { return h.stands()["cart"] == "1.0.0 not_listed" }, 5*pace*time.Second, time.Millisecond)
	policy.unlist("")
	h.looks(changed)
	require.Eventually(t, func() bool { return h.stands()["cart"] != "1.0.0 not_listed" }, 5*pace*time.Second, time.Millisecond)
	staysRefused("the end of another refusal")

	shut(works)
	policy.disable("other")
	h.looks(changed)
	require.Eventually(t, func() bool { return h.stands()["other"] == "1.0.0 disabled" }, 5*pace*time.Second, time.Millisecond)
	h.looks(h.installed.Refresh)
	require.Eventually(t, func() bool { return timesStarted(cart) == 3 }, 5*pace*time.Second, time.Millisecond, "Refresh starts the one, with no call")
	assert.Equal(t, said, h.answers(addressIn(cart)).ErrorMessage(), "it is refused anew")
	assert.Equal(t, "1.0.0 disabled", h.stands()["other"])
	started(3, 2, "one that is refused for another reason is not started")
	policy.disable("")
	h.looks(changed)
	require.Eventually(t, func() bool { return timesStarted(other) == 3 }, 5*pace*time.Second, time.Millisecond, "one that is enabled is started, with no call")
	told := h.answers(addressIn(other))
	assert.Contains(t, told.ErrorMessage(), "ended while starting (exit code 3)", "it is refused anew")
	assert.Equal(t, "1.0.0 handshake_failed", h.stands()["other"])
	started(3, 3, "enabling one tries that one alone")

	open(works)
	shut(goes)
	h.looks(h.installed.Refresh)
	require.Eventually(t, func() bool { return timesStarted(cart) == 4 && timesStarted(other) == 4 }, 5*pace*time.Second, time.Millisecond, "Refresh starts both, with no call")
	assert.Equal(t, "1.0.0 handshake_failed", h.stands()["cart"], "it stays refused until that start has ended")
	assert.Equal(t, said, why("cart"))
	kept := h.call(t, addressIn(cart))
	h.looks(h.installed.Look)
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, "1.0.0 handshake_failed", h.stands()["cart"])
	open(goes)
	end := h.ends(t, 10*pace*time.Second)
	assert.True(t, end.Id.Equals(kept))
	assert.Equal(t, FrameTypeEnd, end.FrameType, "a call that came meanwhile was kept: "+end.ErrorMessage())
	h.comesTo(5*time.Second, map[string]string{"cart": "1.0.0 attached", "other": "1.0.0 attached", "beside": "1.0.0 attached"})
	started(4, 4, "one start each")
}

// TEST25257: an update that is slow to greet, or never does, takes nothing away:
// the version before is called until the update is decided.
func Test25257_the_version_before_is_called_until_its_update_is_decided(t *testing.T) {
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

	h.place("cart", "3.0.0", "hang")
	h.looks(h.installed.Look)
	h.serves(second)
	assert.Equal(t, map[string]string{"cart": "2.0.0 attached"}, h.stands())
	h.comesTo(5*time.Second, map[string]string{"cart": "3.0.0 handshake_failed"})
}

// TEST25258: an update whose former has no files left, its folder gone or holding
// other bytes. A process the former has serves on; once it has ended, a call is told
// that it is being replaced, and the new bytes are not started under its name. With
// no process to begin with, the update is held back at once.
func Test25258_nothing_is_started_from_a_folder_that_holds_other_files(t *testing.T) {
	for name, update := range map[string]func(h *installedHost, former string) (updated string){
		"other bytes": func(h *installedHost, former string) string { return h.place("cart", "1.0.0", "hang") },
		"gone": func(h *installedHost, former string) string {
			require.NoError(h.t, os.RemoveAll(former))
			return h.place("cart", "2.0.0", "hang")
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

				if updated == dir {
					started++ // by its greeting
				}
				require.Eventually(t, func() bool { return timesStarted(dir) == started }, 5*pace*time.Second, time.Millisecond, "the update is being greeted")
				h.endProcess(former)
				told := h.answers(former)
				assert.Equal(t, "CARTRIDGE_UNAVAILABLE", told.ErrorCode())
				class, unnamed := told.AttributionClass()
				assert.NoError(t, unnamed)
				assert.Equal(t, AttributionClassEnvironment, class)
				assert.Equal(t, "cart 1.0.0 is being replaced by an update. Try again in a moment.", told.ErrorMessage())
				assert.Equal(t, started, timesStarted(dir), "nothing is started under the former's name")
			})
		}
	}
}

// TEST25259: what a cartridge said is kept over a restart of its host: it is
// attached without being started, and one that is disabled is named for what it
// can do. One that did not greet is tried again.
func Test25259_a_known_cartridge_is_attached_after_a_restart_without_a_process(t *testing.T) {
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
}

// TEST25254: greetings are kept for the next process, in the form every language
// reads and writes. Two that keep theirs in one file lose none of the other's; why
// one did not greet is kept until it is to be tried again; and what is not
// installed any more is dropped.
func Test25254_greetings_are_kept_for_the_next_process(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	groups := capGroupsFromUrns(t, []string{standard.CapIdentity})
	known, script, silent := greetingKey{"aa", "cart", ""}, greetingKey{"aa", "cart.py", "/usr/bin/python3"}, greetingKey{"bb", "cart", ""}
	one, other := GreetingsKeptIn(data), GreetingsKeptIn(data)
	one.keep(known, keptGreeting{capGroups: groups})
	other.keep(script, keptGreeting{capGroups: groups})
	one.keep(silent, keptGreeting{failed: &CartridgeAttachmentError{
		Kind: CartridgeAttachmentErrorKindHandshakeFailed, Message: "it said nothing", DetectedAtUnixSeconds: 7,
	}})
	next := GreetingsKeptIn(data)
	assert.Len(t, next.kept, 3)
	assert.Equal(t, one.of(silent), next.of(silent))
	assert.Equal(t, []string{standard.CapIdentity}, next.declared("aa"))
	assert.Empty(t, next.declared("bb"))

	written, err := os.ReadFile(filepath.Join(data, GreetingsFile))
	require.NoError(t, err)
	group, err := json.Marshal(groups)
	require.NoError(t, err)
	form := fmt.Sprintf(`{"format": 1, "greetings": [
		{"sha256": "aa", "entry": "cart", "interpreter": null, "greeted": {"cap_groups": %s}},
		{"sha256": "aa", "entry": "cart.py", "interpreter": "/usr/bin/python3", "greeted": {"cap_groups": %s}},
		{"sha256": "bb", "entry": "cart", "interpreter": null, "failed": {"message": "it said nothing", "at_unix_seconds": 7}}]}`, group, group)
	assert.JSONEq(t, form, string(written))
	files, err := os.ReadDir(data)
	require.NoError(t, err)
	assert.Len(t, files, 1, "nothing is left beside it")

	next.ForgetFailures()
	assert.Nil(t, GreetingsKeptIn(data).of(silent))
	next.Retain(map[string]struct{}{"bb": {}})
	assert.Empty(t, GreetingsKeptIn(data).kept)
}

// TEST25255: a file of greetings that cannot be read is begun anew.
func Test25255_a_file_of_greetings_that_cannot_be_read_is_begun_anew(t *testing.T) {
	data := t.TempDir()
	for _, unreadable := range []string{
		"", "{", `{"format": 2, "greetings": []}`, `{"format": 1, "greetings": [{"sha256": "a", "entry": "b", "interpreter": null}]}`,
	} {
		require.NoError(t, os.WriteFile(filepath.Join(data, GreetingsFile), []byte(unreadable), 0o644))
		greetings := GreetingsKeptIn(data)
		assert.Empty(t, greetings.kept, unreadable)
		greetings.keep(greetingKey{"aa", "cart", ""}, keptGreeting{capGroups: capGroupsFromUrns(t, []string{standard.CapIdentity})})
		assert.Len(t, GreetingsKeptIn(data).kept, 1, unreadable)
	}
}

// TEST25265: a cartridge that writes in its own folder as it is started, a cache or a
// log, is known by the bytes the folder has after its greeting, whether it greeted or
// not: no look starts it again. Where an update lands in the folder during the
// greeting, what was said is not taken for the update's: the host looks again by
// itself.
func Test25265_a_cartridge_that_writes_in_its_folder_greets_once(t *testing.T) {
	h := hostOfInstalled(t, t.TempDir(), OpenPolicy{}, NewGreetings(), 10*time.Second)
	writes := func(id, then string) string {
		return h.place(id, "1.0.0", "log "+filepath.Join(h.tree, id, "1.0.0", "log")+"\n"+then)
	}
	sound, broken := writes("sound", ""), writes("broken", "exit 3")
	h.looks(h.installed.Look)
	want := map[string]string{"sound": "1.0.0 attached", "broken": "1.0.0 handshake_failed"}
	h.comesTo(5*time.Second, want)
	for range 2 {
		h.looks(h.installed.Look)
		assert.Equal(t, want, h.stands())
	}
	h.serves(addressIn(sound)) // by the bytes it has now
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, []int{2, 1}, []int{timesStarted(sound), timesStarted(broken)}, "greeted once; and one call")
	_, err := DiscoverCartridges(filepath.Dir(filepath.Dir(filepath.Dir(h.tree))), nightlyDevIdentity(), OpenPolicy{}, h.installed.greetings)
	require.NoError(t, err)
	assert.Equal(t, 1, timesStarted(broken), "nor does a command")

	updated := h.place("updated", "1.0.0", "sleep 1")
	h.looks(h.installed.Look)
	require.Eventually(t, func() bool { return timesStarted(updated) == 1 }, 5*pace*time.Second, time.Millisecond)
	before := hashOf(updated)
	h.place("updated", "1.0.0", "") // nobody tells the host
	want["updated"] = "1.0.0 attached"
	h.comesTo(5*time.Second, want)
	h.serves(addressIn(updated))
	assert.Nil(t, h.installed.greetings.of(greetingKey{before, standInEntry, ""}))
	assert.Equal(t, 3, timesStarted(updated), "two greetings and a call")
}

// TEST25310: a cartridge that writes a new file in its folder as it starts, and takes
// longer to greet than several looks, and writes again, is started once: it is the installation that is
// under way, whatever bytes a look finds there meanwhile. A sound one installed
// meanwhile is used at once. So it is with one that never greets.
func Test25310_a_cartridge_that_writes_as_it_greets_is_started_once(t *testing.T) {
	for name, c := range map[string]struct{ then, comesTo string }{
		"slow":  {"sleep 1.5\nlog %s", "1.0.0 attached"},
		"never": {"hang", "1.0.0 handshake_failed"},
	} {
		t.Run(name, func(t *testing.T) {
			h := hostOfInstalled(t, t.TempDir(), OpenPolicy{}, NewGreetings(), 3*time.Second)
			dir := h.place("writes", "1.0.0", "")
			h.place("writes", "1.0.0", "log "+filepath.Join(dir, "new")+"\n"+strings.Replace(c.then, "%s", filepath.Join(dir, "late"), 1))
			before := hashOf(dir)
			h.looks(h.installed.Look)
			require.Eventually(t, func() bool { return hashOf(dir) != before }, 5*pace*time.Second, time.Millisecond)
			h.place("sound", "1.0.0", "")
			for range 4 {
				h.looks(h.installed.Look)
				h.comesTo(time.Second, map[string]string{"writes": "1.0.0 awaits_greeting", "sound": "1.0.0 attached"})
				assert.Equal(t, 1, h.underWay(), "one place")
			}
			assert.Equal(t, 1, timesStarted(dir))

			// One more look reads the folder now, and hands over what it read only
			// when the greeting has ended.
			// Something is kept that is not installed, so that it looks what to drop.
			h.installed.greetings.keep(greetingKey{"gone", "cart", ""}, keptGreeting{})
			early, err := h.installed.read()
			require.NoError(t, err)
			require.Eventually(t, func() bool { return h.underWay() == 0 }, 8*pace*time.Second, time.Millisecond)
			h.installed.handOver(early)
			h.comesTo(6*time.Second, map[string]string{"writes": c.comesTo, "sound": "1.0.0 attached"})
			h.looks(h.installed.Look)
			h.comesTo(time.Second, map[string]string{"writes": c.comesTo, "sound": "1.0.0 attached"})
			assert.Equal(t, 1, timesStarted(dir), "one process")
			assert.Nil(t, h.installed.greetings.of(greetingKey{"gone", "cart", ""}))
			assert.Zero(t, h.underWay())
		})
	}
}

// TEST25311: an installation that lands in the folder while the one before it is
// being greeted is another: it is started at once and used, and the end of the other
// decides nothing of it and keeps nothing.
func Test25311_an_installation_that_lands_while_another_greets_waits_for_nothing(t *testing.T) {
	h := hostOfInstalled(t, t.TempDir(), OpenPolicy{}, NewGreetings(), 2*time.Second)
	hangs := filepath.Join(t.TempDir(), "hangs")
	dir := h.place("cart", "1.0.0", "log "+hangs+"\nhang")
	h.looks(h.installed.Look)
	require.Eventually(t, func() bool { _, err := os.Stat(hangs); return err == nil }, 5*pace*time.Second, time.Millisecond)
	before := hashOf(dir)
	h.place("cart", "1.0.0", "")
	h.looks(h.installed.Look)
	h.comesTo(time.Second, map[string]string{"cart": "1.0.0 attached"})
	assert.Equal(t, 1, h.underWay(), "the one before it is still being greeted")

	require.Eventually(t, func() bool { return h.underWay() == 0 }, 5*pace*time.Second, time.Millisecond)
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, map[string]string{"cart": "1.0.0 attached"}, h.stands())
	assert.Nil(t, h.installed.greetings.of(greetingKey{before, standInEntry, ""}))
	assert.Equal(t, 2, timesStarted(dir))
}

// endProcess ends the process of a cartridge, and waits until its host knows.
func (h *installedHost) endProcess(of CartridgeAddress) {
	h.t.Helper()
	h.host.mu.Lock()
	for _, cartridge := range h.host.cartridges {
		if cartridge.running() && of.Names(cartridge.installedIdentity) {
			endCartridge(cartridge.process.cmd.Process)
		}
	}
	h.host.mu.Unlock()
	require.Eventually(h.t, func() bool { return !h.handle.Runs(of) }, 8*pace*time.Second, time.Millisecond)
}

// underWay is how many greetings go on.
func (h *installedHost) underWay() int {
	h.installed.greeter.mu.Lock()
	defer h.installed.greeter.mu.Unlock()
	return len(h.installed.greeter.underWay)
}

// TEST25316: a cartridge that writes a new file beside itself as it is called is the
// one it was: several looks find it at the same address, with its one process, and
// greet nothing. After its process has ended a call starts it again, also while an
// update is being greeted. A new host on the same data attaches it without a start.
// Another program put in place under the same record is another cartridge. One that
// did not greet is not carried over: with other bytes it is tried again.
func Test25316_a_cartridge_that_writes_beside_itself_later_is_the_one_it_was(t *testing.T) {
	root, data := t.TempDir(), t.TempDir()
	h := hostOfInstalled(t, root, OpenPolicy{}, GreetingsKeptIn(data), 10*time.Second)
	dir := filepath.Join(h.tree, "cart", "1.0.0")
	h.place("cart", "1.0.0", "calls "+filepath.Join(dir, "calls"))
	broken := h.place("broken", "1.0.0", "exit 3")
	h.looks(h.installed.Look)
	stands := map[string]string{"cart": "1.0.0 attached", "broken": "1.0.0 handshake_failed"}
	h.comesTo(5*time.Second, stands)
	address := addressIn(dir)
	same := func() {
		t.Helper()
		for range 3 {
			h.serves(address)
			require.NotEqual(t, address.Sha256, hashOf(dir), "it has written")
			h.looks(h.installed.Look)
			h.comesTo(time.Second, stands)
			for _, record := range h.host.Announcement().InstalledCartridges {
				assert.Equal(t, record.Id == "cart", address.Names(&record), "at the same address")
			}
		}
	}
	same()
	assert.Equal(t, 2, timesStarted(dir), "one greeting, one process")
	h.endProcess(address)
	same()
	assert.Equal(t, 3, timesStarted(dir), "a call starts it again")

	require.Equal(t, 1, timesStarted(broken))
	require.NoError(t, writeLine(filepath.Join(broken, "late")))
	h.looks(h.installed.Look)
	require.Eventually(t, func() bool { return timesStarted(broken) == 2 }, 5*pace*time.Second, time.Millisecond, "one that did not greet is tried again")

	update := h.place("cart", "2.0.0", "hang")
	h.looks(h.installed.Look)
	require.Eventually(t, func() bool { return timesStarted(update) == 1 }, 5*pace*time.Second, time.Millisecond)
	h.serves(address)
	h.endProcess(address)
	h.serves(address)
	assert.Equal(t, 4, timesStarted(dir), "its folder holds it, beside an update")
	require.NoError(t, os.RemoveAll(update))
	h.looks(h.installed.Look)
	h.comesTo(time.Second, stands)
	h.serves(address)
	assert.Equal(t, 4, timesStarted(dir), "and after the update is gone")
	h.looks(h.installed.Look)
	h.installed.Close()

	h = hostOfInstalled(t, root, OpenPolicy{}, GreetingsKeptIn(data), 10*time.Second)
	h.looks(h.installed.Look)
	h.comesTo(5*time.Second, stands)
	assert.Equal(t, 4, timesStarted(dir), "known, and not started")
	address = addressIn(dir)
	h.serves(address)

	launcher, err := os.ReadFile(filepath.Join(dir, standInEntry))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, standInEntry), append(launcher, '\n'), 0o755))
	h.looks(h.installed.Look)
	require.Eventually(t, func() bool { return timesStarted(dir) == 6 }, 5*pace*time.Second, time.Millisecond, "another program is greeted")
	h.comesTo(5*time.Second, stands)
	require.Eventually(t, func() bool {
		for _, record := range h.host.Announcement().InstalledCartridges {
			if address.Names(&record) {
				return false
			}
		}
		return true
	}, 5*pace*time.Second, time.Millisecond, "and is another")
}

// TEST25317: what is kept while the file of greetings cannot be written is held, each
// beside the others, and what is dropped is gone; once the file can be written it is
// all in it.
func Test25317_greetings_are_held_while_their_file_cannot_be_written(t *testing.T) {
	data := t.TempDir()
	key := func(sha256 string) greetingKey { return greetingKey{sha256, "cart", ""} }
	said := keptGreeting{capGroups: capGroupsFromUrns(t, []string{standard.CapIdentity})}
	greetings := GreetingsKeptIn(data)
	greetings.keep(key("a"), said)
	before, err := os.ReadFile(filepath.Join(data, GreetingsFile))
	require.NoError(t, err)

	writable := unwritable(t, data)
	for _, each := range []string{"b", "c", "d"} {
		greetings.keep(key(each), said)
	}
	greetings.forget(key("b"))
	after, err := os.ReadFile(filepath.Join(data, GreetingsFile))
	require.NoError(t, err)
	require.Equal(t, string(before), string(after), "it cannot be written")
	for each, held := range map[string]bool{"a": true, "b": false, "c": true, "d": true} {
		assert.Equal(t, held, greetings.of(key(each)) != nil, each)
	}

	writable()
	greetings.keep(key("e"), said)
	next := GreetingsKeptIn(data)
	assert.Len(t, next.kept, 4)
	for _, each := range []string{"a", "c", "d", "e"} {
		assert.NotNil(t, next.of(key(each)), each)
	}
}

// TEST25318: a cartridge that is disabled, or gone, while it waits for its turn to be
// greeted is not started when its turn comes, and those that wait with it are. It is
// greeted once it is enabled again. A host that has closed starts none that waits.
func Test25318_a_cartridge_that_waits_no_more_for_its_greeting_is_not_started(t *testing.T) {
	policy := &changingPolicy{}
	h := hostOfInstalled(t, t.TempDir(), policy, NewGreetings(), 3*time.Second)
	stands := make(map[string]string)
	// fills has every place taken by a cartridge that says nothing.
	fills := func(name string) {
		t.Helper()
		var silent []string
		for at := range discoveredTogether {
			id := fmt.Sprintf("%s%d", name, at)
			silent = append(silent, h.place(id, "1.0.0", "hang"))
			stands[id] = "1.0.0 handshake_failed"
		}
		h.looks(h.installed.Look)
		for _, dir := range silent {
			require.Eventually(t, func() bool { return timesStarted(dir) == 1 }, 2*pace*time.Second, time.Millisecond)
		}
	}
	fills("silent")
	disabled, former := h.place("disabled", "1.0.0", ""), h.place("updated", "1.0.0", "")
	h.place("waits", "1.0.0", "")
	h.looks(h.installed.Look)
	policy.disable("disabled")
	h.installed.PolicyChanged()
	h.place("updated", "2.0.0", "")
	h.looks(h.installed.Look)
	require.Equal(t, discoveredTogether+4, h.underWay(), "the places are taken still")
	stands["disabled"], stands["updated"], stands["waits"] = "1.0.0 disabled", "2.0.0 attached", "1.0.0 attached"
	h.comesTo(10*time.Second, stands)
	require.Eventually(t, func() bool { return h.underWay() == 0 }, 5*pace*time.Second, time.Millisecond)
	assert.Equal(t, 0, timesStarted(disabled), "disabled")
	assert.Equal(t, 0, timesStarted(former), "another version is taken")

	policy.disable("")
	h.installed.PolicyChanged()
	stands["disabled"] = "1.0.0 attached"
	h.comesTo(5*time.Second, stands)

	fills("more")
	closed := h.place("closed", "1.0.0", "")
	h.looks(h.installed.Look)
	h.installed.Close()
	require.Eventually(t, func() bool { return h.underWay() == 0 }, 10*pace*time.Second, time.Millisecond)
	assert.Equal(t, 0, timesStarted(closed), "its host has closed")
}

// TEST25324: a copy of a cartridge in a folder of another name has its address, and
// takes nothing of it: a cartridge that is disabled while it serves a call is stopped
// at once and says that it is disabled, its copy says that it is one, and both are
// announced, whichever folder comes first.
func Test25324_a_cartridge_and_its_copy_are_each_refused_for_their_own_reason(t *testing.T) {
	for _, copied := range []string{"a-copy", "z-copy"} {
		t.Run(copied, func(t *testing.T) {
			policy := &changingPolicy{}
			h := hostOfInstalled(t, t.TempDir(), policy, NewGreetings(), 10*time.Second)
			dir := h.place("cart", "1.0.0", "")
			copyCartridge(t, dir, filepath.Join(h.tree, copied, "1.0.0"))
			said := func() []string {
				var said []string
				for _, record := range h.host.Announcement().InstalledCartridges {
					kind := "attached"
					if record.AttachmentError != nil {
						kind = string(record.AttachmentError.Kind)
					}
					said = append(said, record.Id+" "+kind)
				}
				return said
			}
			h.looks(h.installed.Look)
			require.Eventually(t, func() bool {
				return assert.ObjectsAreEqual([]string{"cart attached", "cart duplicate"}, said())
			}, 5*pace*time.Second, time.Millisecond, "%v", said())
			address := addressIn(dir)
			h.serves(address)

			begun := identityProbeFrames(NewMessageIdRandom(), NewMessageIdFromUint(7))[0]
			address.Stamp(begun)
			require.NoError(t, h.writer.WriteFrame(begun))
			require.Eventually(t, func() bool {
				h.host.mu.Lock()
				defer h.host.mu.Unlock()
				return len(h.host.incomingRxids) == 1
			}, 5*pace*time.Second, time.Millisecond, "it serves a call")
			policy.disable("cart")
			h.installed.PolicyChanged()
			assert.True(t, h.ends(t, 5*pace*time.Second).Id.Equals(begun.Id), "stopped at once")
			assert.False(t, h.handle.Runs(address))
			assert.ElementsMatch(t, []string{"cart disabled", "cart duplicate"}, said())
		})
	}
}
