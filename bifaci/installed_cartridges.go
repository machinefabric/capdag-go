package bifaci

import (
	"log/slog"
	"slices"
	"sync"
	"time"

	model "github.com/machinefabric/capdag-go/formal"
	lungo "github.com/machinefabric/lungo-go"
)

// InstalledCartridges keeps what is installed in a folder decided, for the host
// that holds it: it looks at the folder when it is told to, greets beside the
// looks the cartridges that have not greeted, and hands over the whole picture,
// each cartridge with where it stands, whenever one is decided anew.
//
// A cartridge that has not greeted yet holds back itself alone. Nothing waits for
// it: a look starts no cartridge, and every other one is used meanwhile. What the
// host attached of the same cartridge before, an earlier version or other bytes,
// goes on standing in its place until it is decided
// (CapDAG.Registry.Standing.formerStays), as long as it can still be called: its
// process runs, or its own files are still there.
type InstalledCartridges struct {
	root      string
	identity  *DiscoveryIdentity
	policy    DiscoveryPolicy
	greetings *Greetings
	greeter   *greeter
	host      RosterHost

	// looking is held by the look under way: another waits its turn.
	looking sync.Mutex
	mu      sync.Mutex
	look    *cartridgeLook
	picture []DiscoveredCartridge
	// endedMeanwhile are the greetings that have ended since the last look began:
	// what it read of their folders may be older.
	endedMeanwhile []greetingEnd
	closed         bool
}

// RosterHost is the host InstalledCartridges decides for: a running host's
// CartridgeProcessHandle.
type RosterHost interface {
	// SyncRoster takes the whole picture. Each is given in its turn.
	SyncRoster(Roster)
	// TryAgain starts at once the cartridge of this identity, or every one when only
	// is nil, whose last start failed. It is given in its turn, after the picture.
	TryAgain(only *CartridgeAddress)
	// Runs reports whether the cartridge of this identity has a process.
	Runs(CartridgeAddress) bool
}

// NewInstalledCartridges keeps the cartridges installed under root decided for
// host. It hands over nothing before the first Look. A cartridge that did not
// greet when the host last ran is tried again. policy is asked whenever a cartridge
// is decided, also as a greeting ends beside everything else: it must bear that
// while its owner changes what it says.
func NewInstalledCartridges(root string, identity *DiscoveryIdentity, policy DiscoveryPolicy, greetings *Greetings, host RosterHost) *InstalledCartridges {
	greetings.ForgetFailures()
	return installedWithin(root, identity, policy, greetings, host, CartridgeStartTimeout)
}

// installedWithin is NewInstalledCartridges, giving each cartridge limit to greet.
func installedWithin(root string, identity *DiscoveryIdentity, policy DiscoveryPolicy, greetings *Greetings, host RosterHost, limit time.Duration) *InstalledCartridges {
	return &InstalledCartridges{
		root: root, identity: identity, policy: policy, greetings: greetings, greeter: newGreeter(greetings, limit), host: host,
	}
}

// Look looks at the folder and hands over what it found. It starts no cartridge
// and waits for none. An error is a folder that cannot be read: the picture
// stands as it was.
func (c *InstalledCartridges) Look() error {
	c.looking.Lock()
	defer c.looking.Unlock()
	look, err := c.read()
	if err != nil {
		return err
	}
	c.handOver(look)
	return nil
}

// read reads the folder. Greetings may end while it does. It waits for the disk
// alone, and no lock but looking is held.
func (c *InstalledCartridges) read() (*cartridgeLook, error) {
	c.mu.Lock()
	c.endedMeanwhile = nil
	c.mu.Unlock()
	look, err := lookAtCartridges(c.root, c.identity)
	if err != nil {
		return nil, err
	}
	look.readOthers(c.greetings)
	return look, nil
}

// handOver has what was read stand, in one step with what the greetings came to
// that ended since the reading began.
func (c *InstalledCartridges) handOver(look *cartridgeLook) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	for _, end := range c.endedMeanwhile {
		look.greeted(end)
	}
	look.carryOver(c.picture, c.greetings)
	c.look = look
	look.retainGreetings(c.picture, c.greetings)
	c.settleLocked()
}

// Refresh is a person asking anew: a cartridge that did not greet, or that could not
// be started for a call, is tried again, and stays refused meanwhile.
func (c *InstalledCartridges) Refresh() error {
	c.greetings.ForgetFailures()
	if err := c.Look(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.host.TryAgain(nil)
	}
	return nil
}

// PolicyChanged decides every cartridge anew by what the policy says now, without
// a look at the folder. One that did not greet, or that could not be started for a
// call, and is enabled again is tried again.
func (c *InstalledCartridges) PolicyChanged() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.look != nil {
		c.settleLocked()
	}
}

// Close ends the handing over. A greeting that goes on ends by itself, and none is
// begun.
func (c *InstalledCartridges) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
}

// settleLocked decides every cartridge by what is known now, hands the picture
// over, and has those greeted that wait for it. Caller holds c.mu.
func (c *InstalledCartridges) settleLocked() {
	if c.closed {
		return
	}
	disabled := disabledIn(c.picture)
	now := c.look.stands(c.policy, c.greetings)
	if c.forgetFailuresOf(disabled, now) {
		now = c.look.stands(c.policy, c.greetings)
	}
	c.picture = besideFormer(c.picture, now, c.look.stillCallable(c.host))
	c.host.SyncRoster(RosterOf(c.picture))
	still := disabledIn(c.picture)
	for _, cartridge := range disabled {
		if !slices.ContainsFunc(still, cartridge.Equal) {
			c.host.TryAgain(&cartridge)
		}
	}
	c.greetLocked(c.look.awaitGreeting(c.policy, c.greetings))
}

func (c *InstalledCartridges) greetLocked(awaiting []scannedCartridge) {
	c.greeter.greet(awaiting, c.awaited, c.greeted)
}

// awaited reports whether a cartridge waits for its greeting still, now that there is
// a place for it: it may be disabled, refused or gone since. One that does not is let
// go in the same step, so that whoever has it wait again later has it greeted, and so
// that another folder with the same bytes, which waited for this one, has its turn.
func (c *InstalledCartridges) awaited(cartridge *scannedCartridge) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	var awaiting []scannedCartridge
	if !c.closed {
		awaiting = c.look.awaitGreeting(c.policy, c.greetings)
	}
	for at := range awaiting {
		if awaiting[at].found.VersionDir == cartridge.found.VersionDir &&
			(awaiting[at].installation.is(cartridge.installation) || awaiting[at].greetsAs() == cartridge.greetsAs()) {
			return true
		}
	}
	c.greeter.release(cartridge.installation)
	c.greetLocked(awaiting)
	return false
}

// greeted is the greeting of a cartridge having ended: it is decided. Where another
// installation has landed in its folder meanwhile, the host looks again.
func (c *InstalledCartridges) greeted(end greetingEnd) {
	c.mu.Lock()
	c.greeter.release(end.installation)
	if !end.replaced {
		c.look.greeted(end)
		c.endedMeanwhile = append(c.endedMeanwhile, end)
		c.settleLocked()
	}
	c.mu.Unlock()
	if end.replaced {
		if err := c.Look(); err != nil {
			slog.Error("the installed cartridges cannot be looked at again after one was replaced while it was being started", "error", err)
		}
	}
}

// stillCallable says of a cartridge that stood before whether it can still be
// called, and has it say of itself what it can no longer do: one whose folder holds
// other files by now is served by the process it has, and is not started again.
func (l *cartridgeLook) stillCallable(host RosterHost) func(former *DiscoveredCartridge) bool {
	return func(former *DiscoveredCartridge) bool {
		former.filesGone = !l.holds(former)
		return !former.filesGone || host.Runs(former.address())
	}
}

// holds reports whether the folder of a cartridge that stood before holds it still:
// the same installation, whatever it has written beside itself, or the same bytes.
// Each folder is read once for a look.
func (l *cartridgeLook) holds(former *DiscoveredCartridge) bool {
	for at := range l.scanned {
		if l.scanned[at].found.VersionDir == former.VersionDir {
			return l.scanned[at].found.Sha256 == former.Sha256
		}
	}
	if former.installation.is(installationOf(former.VersionDir, former.EntryPoint)) {
		return true
	}
	if l.read == nil {
		l.read = make(map[string]string)
	}
	hash, read := l.read[former.VersionDir]
	if !read {
		// A folder that is gone has no hash.
		hash, _ = HashCartridgeDirectory(former.VersionDir)
		l.read[former.VersionDir] = hash
	}
	return hash == former.Sha256
}

// disabledIn is each cartridge a picture has disabled.
func disabledIn(picture []DiscoveredCartridge) []CartridgeAddress {
	var disabled []CartridgeAddress
	for i := range picture {
		if picture[i].Error != nil && picture[i].Error.Kind == CartridgeAttachmentErrorKindDisabled {
			disabled = append(disabled, picture[i].address())
		}
	}
	return disabled
}

// forgetFailuresOf forgets why a cartridge did not greet when it was among the
// disabled and is enabled now, and reports whether there was one.
func (c *InstalledCartridges) forgetFailuresOf(disabled []CartridgeAddress, now []DiscoveredCartridge) bool {
	again := false
	for at := range now {
		if slices.ContainsFunc(disabled, now[at].address().Equal) && failedToGreet(now[at].standing) {
			c.greetings.forget(c.look.scanned[at].greetsAs())
			again = true
		}
	}
	return again
}

func failedToGreet(standing model.Standing) bool {
	refused, isRefused := standing.(model.StandingRefused)
	if !isRefused {
		return false
	}
	_, failed := refused.Why.(model.RefusedForNoGreeting)
	return failed
}

func (d *DiscoveredCartridge) address() CartridgeAddress {
	return CartridgeAddress{RegistryURL: d.RegistryURL, Channel: d.Channel, Id: d.Id, Version: d.Version, Sha256: d.Sha256}
}

// besideFormer is the picture now, in which what stood of a cartridge in the
// picture before goes on standing in place of one that has not greeted yet, where
// the model says so (CapDAG.Registry.Standing.formerStays). callable says whether
// one can still be called.
func besideFormer(before, now []DiscoveredCartridge, callable func(former *DiscoveredCartridge) bool) []DiscoveredCartridge {
	type cartridge struct {
		registry, id string
		channel      CartridgeChannel
	}
	of := func(d *DiscoveredCartridge) cartridge {
		known := cartridge{id: d.Id, channel: d.Channel}
		if d.RegistryURL != nil {
			known.registry = *d.RegistryURL
		}
		return known
	}
	picture := make([]DiscoveredCartridge, len(now))
	for at := range now {
		picture[at] = now[at]
		if !awaitsGreeting(now[at].standing) {
			continue
		}
		for was := range before {
			former := &before[was]
			if of(former) != of(&now[at]) {
				continue
			}
			same := former.address().String() == now[at].address().String()
			if decided(model.FormerStays(lungo.Some(former.standing), same, callable(former), now[at].standing)) {
				picture[at] = *former
				break
			}
		}
	}
	return picture
}
