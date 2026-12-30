package bifaci

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const silentScript = "exec sleep 300"

// installedOnDisk is an install directory of shell scripts, and beside it what
// they say and how often each was started.
type installedOnDisk struct {
	t          *testing.T
	root, kept string
}

func newInstalledOnDisk(t *testing.T) *installedOnDisk {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the stand-ins are shell scripts")
	}
	return &installedOnDisk{t: t, root: t.TempDir(), kept: t.TempDir()}
}

// place installs version of name, a script that does this once it wrote down
// that it was started.
func (d *installedOnDisk) place(name, version, does string) string {
	d.t.Helper()
	cartridgeJSON := strings.NewReplacer(
		`"name":"cart"`, fmt.Sprintf(`"name":%q`, name),
		`"version":"1.0.0"`, fmt.Sprintf(`"version":%q`, version),
	).Replace(devCartridgeJSON("nightly", 1))
	installFixture(d.t, d.root, "dev", "nightly", name, version, &cartridgeJSON, "cart")
	versionDir := filepath.Join(d.root, "dev", fmt.Sprintf("v%d", CartridgeRegistryVersion), "nightly", name, version)
	script := fmt.Sprintf("#!/bin/sh\necho %s >> '%s'\n%s\n", version, d.startsAt(name), does)
	require.NoError(d.t, os.WriteFile(filepath.Join(versionDir, "cart"), []byte(script), 0o755))
	return versionDir
}

func (d *installedOnDisk) startsAt(name string) string { return filepath.Join(d.kept, name+".starts") }

func (d *installedOnDisk) starts(name string) int {
	written, err := os.ReadFile(d.startsAt(name))
	if os.IsNotExist(err) {
		return 0
	}
	require.NoError(d.t, err)
	return strings.Count(string(written), "\n")
}

// greets is what a script does that greets its host.
func (d *installedOnDisk) greets() string {
	d.t.Helper()
	manifest, err := json.Marshal(map[string]any{
		"name": "cart", "version": "1.0.0", "channel": "nightly", "registry_url": nil,
		"description": "Greets", "cap_groups": []any{},
	})
	require.NoError(d.t, err)
	hello, err := EncodeFrame(NewHelloWithManifest(
		DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit, manifest, PoolStates{}))
	require.NoError(d.t, err)
	saidAt := filepath.Join(d.kept, "hello")
	said := append(binary.BigEndian.AppendUint32(nil, uint32(len(hello))), hello...)
	require.NoError(d.t, os.WriteFile(saidAt, said, 0o644))
	return fmt.Sprintf("cat '%s'\nexec sleep 300", saidAt)
}

func (d *installedOnDisk) looking(limit time.Duration) (*InstalledCartridges, func() []InstalledCartridge) {
	d.t.Helper()
	installed, err := installedCartridgesGiving(limit)
	require.NoError(d.t, err)
	d.t.Cleanup(installed.Close)
	return installed, func() []InstalledCartridge {
		d.t.Helper()
		looked, err := installed.Look(d.root, nightlyDevIdentity())
		require.NoError(d.t, err)
		return looked
	}
}

// runsAs is the version name runs as now, empty when it does not run.
func runsAs(looked []InstalledCartridge, name string) string {
	for _, found := range looked {
		if found.Known != nil && found.Known.Kind == DiscoveredCartridgeDirectory && found.Known.Id == name {
			return found.Known.Version
		}
	}
	return ""
}

func awaitNews(t *testing.T, installed *InstalledCartridges, within time.Duration, why string) {
	t.Helper()
	select {
	case <-installed.News():
	case <-time.After(within):
		t.Fatal(why)
	}
}

// TEST25076: More silent installed cartridges than are greeted together hold no
// other back: one that greets is found by the news within a few seconds of the
// first look, which itself takes no longer than its patience, and each was
// started once.
func Test25076_however_many_are_silent_the_next_is_greeted(t *testing.T) {
	// Placed at once, it takes the place of the first that is silent; a little
	// later others have taken every place again.
	for _, placedAfter := range []time.Duration{0, 300 * time.Millisecond} {
		t.Run(fmt.Sprintf("placed after %v", placedAfter), func(t *testing.T) {
			theNextIsGreeted(t, placedAfter)
		})
	}
}

func theNextIsGreeted(t *testing.T, placedAfter time.Duration) {
	onDisk := newInstalledOnDisk(t)
	names := []string{"good"}
	for n := 0; n < greetedTogether*2; n++ {
		name := fmt.Sprintf("a-silent-%d", n)
		names = append(names, name)
		onDisk.place(name, "1.0.0", silentScript)
	}
	installed, look := onDisk.looking(CartridgeStartTimeout)
	began := time.Now()
	first := look()
	assert.Less(t, time.Since(began), 2*GreetingPatience)
	require.Len(t, first, greetedTogether*2)
	for _, found := range first {
		assert.NotNil(t, found.Greeting)
		assert.Nil(t, found.Known)
	}

	time.Sleep(placedAfter)
	onDisk.place("good", "1.0.0", onDisk.greets())
	ends := time.Now().Add(5 * GreetingPatience)
	for {
		looked := look()
		if runsAs(looked, "good") != "" {
			break
		}
		for _, found := range looked {
			if found.Known != nil && found.Known.Id == "good" {
				require.Nil(t, found.Known.Error, "it failed")
			}
		}
		awaitNews(t, installed, time.Until(ends), "it waited for the silent ones")
	}
	// Those already waited for cost a later look nothing.
	began = time.Now()
	look()
	assert.Less(t, time.Since(began), GreetingPatience/2)
	// The disk's order says who comes first, so silent ones may be started after
	// it.
	assert.Eventually(t, func() bool {
		for _, name := range names {
			if onDisk.starts(name) == 0 {
				return false
			}
		}
		return true
	}, 5*GreetingPatience, 50*time.Millisecond, "every one is started")
	for _, name := range names {
		assert.Equal(t, 1, onDisk.starts(name), name)
	}
}

// TEST25077: An update that has not greeted yet leaves the installed version
// serving, and replaces it once it has; a version that is removed is gone at
// once.
func Test25077_an_update_being_greeted_leaves_the_earlier_version_serving(t *testing.T) {
	onDisk := newInstalledOnDisk(t)
	onDisk.place("cart", "1.0.0", onDisk.greets())
	installed, look := onDisk.looking(CartridgeStartTimeout)
	require.Equal(t, "1.0.0", runsAs(look(), "cart"))

	update := onDisk.place("cart", "2.0.0", "sleep 3\n"+onDisk.greets())
	looked := look()
	require.Len(t, looked, 1)
	require.NotNil(t, looked[0].Greeting)
	assert.Equal(t, "2.0.0", looked[0].Greeting.Version)
	assert.Equal(t, "1.0.0", runsAs(looked, "cart"))
	awaitNews(t, installed, 10*time.Second, "its answer is news")
	assert.Equal(t, "2.0.0", runsAs(look(), "cart"))

	require.NoError(t, os.RemoveAll(filepath.Dir(update)))
	assert.Empty(t, look())
}

// TEST25078: A cartridge that failed to greet is not started again by a look,
// and is by one made anew or once its files change; what it said before stands
// meanwhile.
func Test25078_a_failed_cartridge_is_tried_again_only_for_a_reason(t *testing.T) {
	onDisk := newInstalledOnDisk(t)
	failed := func(looked []InstalledCartridge) string {
		t.Helper()
		require.Len(t, looked, 1)
		require.NotNil(t, looked[0].Known)
		require.NotNil(t, looked[0].Known.Error, "it does not run")
		assert.Equal(t, CartridgeAttachmentErrorKindHandshakeFailed, looked[0].Known.Error.Kind)
		return looked[0].Known.Error.Message
	}
	onDisk.place("cart", "1.0.0", "exit 3")
	installed, look := onDisk.looking(4 * time.Second)
	for i := 0; i < 3; i++ {
		failed(look())
	}
	assert.Equal(t, 1, onDisk.starts("cart"))
	_, err := installed.LookAnew(onDisk.root, nightlyDevIdentity())
	require.NoError(t, err)
	assert.Equal(t, 2, onDisk.starts("cart"))

	// Another way to fail: silent, until the time it is given runs out.
	onDisk.place("cart", "1.0.0", silentScript)
	looked := look()
	assert.NotNil(t, looked[0].Greeting)
	assert.NotContains(t, failed(looked), "did not greet", "what it said before stands")
	awaitNews(t, installed, 10*time.Second, "that it failed is news")
	assert.Contains(t, failed(look()), "did not greet its host within 4 s")
	assert.Equal(t, 3, onDisk.starts("cart"))
}
