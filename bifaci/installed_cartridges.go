package bifaci

// The cartridges installed under a root, for a host that lives on. Mirrors the
// reference's installed_cartridges.
//
// DiscoverCartridges answers once every cartridge it starts has greeted it or
// run out of time, which is right for a caller that asks once. A host that
// serves meanwhile asks an InstalledCartridges: it looks at the disk, greets
// what it has not greeted yet beside its caller, and says what is known now. A
// cartridge that never answers holds a look up for GreetingPatience in its life
// and no other cartridge at all.
//
// A cartridge is started for what it can do once, for as long as what is
// installed stays the same, however often it is looked for. Which cartridge is
// greeted, and when, and what is gone by until it has answered, are the proved
// model's (formal/CapDAG/Bifaci/Greet.lean, Installed); here the files are read,
// the cartridges started and the time kept.

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io/fs"
	"math/big"
	"path/filepath"
	"sync"
	"time"

	model "github.com/machinefabric/capdag-go/formal"
)

// GreetingPatience is how long a look waits for a cartridge it found, from when
// it was first found: what a host's check waits for a silent cartridge. One
// started that long ago without an answer no longer counts among those greeted
// together either, so however many are silent, the next is greeted.
const GreetingPatience = HostPatience

// InstalledCartridge is an installed cartridge, as far as it is known.
type InstalledCartridge struct {
	// Known is what a host goes by now; nil for a cartridge that has yet to say
	// anything. While the cartridge is being greeted it is what was known of the
	// one installed in its place before (an earlier version, or this one before
	// its files changed or it was to be greeted anew).
	Known *DiscoveredCartridge
	// Greeting is set while the cartridge is being greeted.
	Greeting *GreetingCartridge
}

// GreetingCartridge is an installed cartridge that is being greeted.
type GreetingCartridge struct {
	VersionDir  string
	Id          string
	Channel     CartridgeChannel
	RegistryURL *string
	Version     string
}

// InstalledCartridges is what a host knows of the cartridges installed. Its
// methods may be called from any goroutine.
type InstalledCartridges struct {
	limit time.Duration

	mu        sync.Mutex
	installed model.Installed
	// cartridges is the cartridge in each version directory asked.
	cartridges map[string]*cartridgeToGreet
	// found is when each greeting's cartridge was found.
	found map[int64]time.Time
	// going stops each greeting that goes on.
	going map[int64]context.CancelFunc
	// answers is the last answer of each cartridge.
	answers map[string]DiscoveredCartridge
	// failed is why the model could not decide, which no look goes on from.
	failed error
	// answered is closed, and made anew, at each answer.
	answered chan struct{}

	news chan struct{}
}

// NewInstalledCartridges is an InstalledCartridges that knows of none yet.
func NewInstalledCartridges() (*InstalledCartridges, error) {
	return installedCartridgesGiving(CartridgeStartTimeout)
}

// installedCartridgesGiving gives each cartridge it starts limit to greet.
func installedCartridgesGiving(limit time.Duration) (*InstalledCartridges, error) {
	nothing, err := model.Nothing()
	if err != nil {
		return nil, undecided(err)
	}
	return &InstalledCartridges{
		limit:      limit,
		installed:  nothing,
		cartridges: map[string]*cartridgeToGreet{},
		found:      map[int64]time.Time{},
		going:      map[int64]context.CancelFunc{},
		answers:    map[string]DiscoveredCartridge{},
		answered:   make(chan struct{}),
		news:       make(chan struct{}, 1),
	}, nil
}

func undecided(err error) error {
	return fmt.Errorf("how the installed cartridges are greeted could not be decided: %w", err)
}

func greetedAtOnce() *big.Int { return big.NewInt(greetedTogether) }

// Look is what is installed under cartridgesRoot, classified as
// DiscoverCartridges does. Cartridges found for the first time are waited for,
// GreetingPatience at most; one that takes longer is Greeting, and News says when
// a later look knows more.
func (c *InstalledCartridges) Look(cartridgesRoot string, identity *DiscoveryIdentity) ([]InstalledCartridge, error) {
	return c.look(cartridgesRoot, identity, false)
}

// LookAnew is Look, greeting every cartridge anew that has answered, for whoever
// asks to try again.
func (c *InstalledCartridges) LookAnew(cartridgesRoot string, identity *DiscoveryIdentity) ([]InstalledCartridge, error) {
	return c.look(cartridgesRoot, identity, true)
}

// News has a value once a cartridge answered that a look said was still being
// greeted, for one reader.
func (c *InstalledCartridges) News() <-chan struct{} { return c.news }

// Close stops every greeting that goes on.
func (c *InstalledCartridges) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for nth, stop := range c.going {
		stop()
		delete(c.going, nth)
	}
}

func (c *InstalledCartridges) look(root string, identity *DiscoveryIdentity, anew bool) ([]InstalledCartridge, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Scanned and taken up as one, so of two looks the later scan stands.
	scanned, err := scanCartridges(root, identity)
	if err != nil {
		return nil, err
	}
	if err := c.takeUp(scanned, anew); err != nil {
		return nil, err
	}
	for {
		var until time.Time
		for _, asked := range c.installed.Asked {
			if _, ended := asked.Stage.(model.StageAnswered); ended {
				continue
			}
			if ends := c.found[asked.Nth.Int64()].Add(GreetingPatience); ends.After(until) {
				until = ends
			}
		}
		left := time.Until(until)
		if left <= 0 {
			break
		}
		answered := c.answered
		c.mu.Unlock()
		clock := time.NewTimer(left)
		select {
		case <-answered:
		case <-clock.C:
		}
		clock.Stop()
		c.mu.Lock()
	}
	if c.failed != nil {
		return nil, c.failed
	}
	looked := make([]InstalledCartridge, 0, len(scanned))
	for i := range scanned {
		found, err := c.stands(&scanned[i])
		if err != nil {
			return nil, err
		}
		if found != nil {
			looked = append(looked, *found)
		}
	}
	told, err := model.Told(c.installed)
	if err != nil {
		return nil, undecided(err)
	}
	c.installed = told
	return looked, nil
}

// stands is how a cartridge a scan found stands now; nil when a later look found
// it gone.
func (c *InstalledCartridges) stands(scanned *scannedCartridge) (*InstalledCartridge, error) {
	if scanned.toGreet == nil {
		return &InstalledCartridge{Known: &scanned.classified}, nil
	}
	for _, asked := range c.installed.Asked {
		if asked.Found.Place != scanned.toGreet.versionDir {
			continue
		}
		goesBy, err := model.InstalledGoesBy(c.installed, asked)
		if err != nil {
			return nil, undecided(err)
		}
		cj := c.cartridges[asked.Found.Place].cartridge
		greeting := &GreetingCartridge{
			VersionDir:  asked.Found.Place,
			Id:          cj.Name,
			Channel:     CartridgeChannel(cj.Channel),
			RegistryURL: cj.RegistryURL,
			Version:     cj.Version,
		}
		answer := c.answers[asked.Found.Cartridge]
		switch goesBy.(type) {
		case model.GoesByItsAnswer:
			return &InstalledCartridge{Known: &answer}, nil
		case model.GoesByTheLastAnswer:
			return &InstalledCartridge{Known: &answer, Greeting: greeting}, nil
		case model.GoesByNothingYet:
			return &InstalledCartridge{Greeting: greeting}, nil
		default:
			return nil, undecided(fmt.Errorf("a cartridge is gone by as %T, which is nothing known", goesBy))
		}
	}
	return nil, nil
}

// takeUp takes up what a scan found.
func (c *InstalledCartridges) takeUp(scanned []scannedCartridge, anew bool) error {
	c.cartridges = map[string]*cartridgeToGreet{}
	found := []model.Found{}
	for _, cartridge := range scanned {
		if cartridge.toGreet == nil {
			continue
		}
		place := cartridge.toGreet.versionDir
		c.cartridges[place] = cartridge.toGreet
		found = append(found, model.Found{Place: place, Cartridge: filepath.Dir(place), Files: filesIn(place)})
	}
	installed, err := model.Look(greetedAtOnce(), anew, found, c.installed)
	if err != nil {
		return undecided(err)
	}
	return c.carryOut(installed)
}

// carryOut has the model stand at installed: it stops the greetings that are not
// to go on, and starts those that are to and do not.
func (c *InstalledCartridges) carryOut(installed model.Installed) error {
	running, err := model.Running(installed)
	if err != nil {
		return undecided(err)
	}
	found := make(map[int64]time.Time, len(installed.Asked))
	for _, asked := range installed.Asked {
		nth := asked.Nth.Int64()
		since, known := c.found[nth]
		if !known {
			since = time.Now()
		}
		found[nth] = since
	}
	c.found = found
	answers := make(map[string]DiscoveredCartridge, len(installed.Answers))
	for _, cartridge := range installed.Answers {
		answers[cartridge] = c.answers[cartridge]
	}
	c.answers = answers

	toGoOn := make(map[int64]bool, len(running))
	for _, asked := range running {
		toGoOn[asked.Nth.Int64()] = true
	}
	for nth, stop := range c.going {
		if !toGoOn[nth] {
			stop()
			delete(c.going, nth)
		}
	}
	for _, asked := range running {
		nth := asked.Nth.Int64()
		if _, goes := c.going[nth]; goes {
			continue
		}
		ctx, stop := context.WithCancel(context.Background())
		c.going[nth] = stop
		go c.greet(ctx, nth, c.cartridges[asked.Found.Place])
	}
	c.installed = installed
	return nil
}

// greet is the nth greeting.
func (c *InstalledCartridges) greet(ctx context.Context, nth int64, cartridge *cartridgeToGreet) {
	late := time.AfterFunc(GreetingPatience, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		installed, err := model.InstalledLate(greetedAtOnce(), big.NewInt(nth), c.installed)
		if err != nil {
			c.failed = undecided(err)
		} else if err := c.carryOut(installed); err != nil {
			c.failed = err
		}
	})
	answer := cartridge.greet(ctx, c.limit)
	late.Stop()

	c.mu.Lock()
	defer c.mu.Unlock()
	if ctx.Err() != nil {
		return
	}
	news, err := c.take(nth, answer)
	if err != nil {
		c.failed = err
		news = true
	}
	close(c.answered)
	c.answered = make(chan struct{})
	if news {
		select {
		case c.news <- struct{}{}:
		default:
		}
	}
}

// take takes the nth greeting's answer, and says whether it is news.
func (c *InstalledCartridges) take(nth int64, answer DiscoveredCartridge) (bool, error) {
	asked, err := model.Awaited(big.NewInt(nth), c.installed)
	if err != nil {
		return false, undecided(err)
	}
	if !asked.Valid {
		// Of a cartridge that is gone or changed.
		return false, nil
	}
	c.answers[asked.Value.Found.Cartridge] = answer
	before := c.installed.News
	installed, err := model.Answered(greetedAtOnce(), big.NewInt(nth), c.installed)
	if err != nil {
		return false, undecided(err)
	}
	return installed.News.Cmp(before) != 0, c.carryOut(installed)
}

// filesIn is the files in folder as they are, in words that differ when one
// changes. What cannot be looked at is left out; the next look differs if that
// changes.
func filesIn(folder string) string {
	hash := sha256.New()
	_ = filepath.WalkDir(folder, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		if is, err := entry.Info(); err == nil {
			fmt.Fprintf(hash, "%q %d %d\n", path, is.Size(), is.ModTime().UnixNano())
		}
		return nil
	})
	return fmt.Sprintf("%x", hash.Sum(nil))
}
