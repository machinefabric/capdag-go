package bifaci

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func nightlyDevIdentity() *DiscoveryIdentity {
	return &DiscoveryIdentity{
		Channel:                  CartridgeChannelNightly,
		RegistryURL:              nil,
		FabricManifestVersion:    1,
		CartridgeRegistryVersion: CartridgeRegistryVersion,
		// A root that ships no bundle. Every test that is not ABOUT the bundle
		// scans a tree nothing built, so a cartridge claiming to be bundled
		// there is in the wrong place — which is what this says.
		Bundle: NoBundle("this directory is not a build's bundle"),
	}
}

// bundledIdentity is an identity whose bundled cartridges are proven by
// manifest.
//
// The manifest is built here rather than verified, because what is under test
// is what discovery DOES with a proof. This mirror carries no chain
// verification at all — the Rust library is the only implementation of it —
// which is exactly why the proof is a parameter.
func bundledIdentity(manifest BundleManifest) *DiscoveryIdentity {
	identity := nightlyDevIdentity()
	identity.Bundle = ProvenBundle(manifest)
	return identity
}

// installFixture lays down
// {root}/{slug}/v{CartridgeRegistryVersion}/{channelFolder}/{name}/{version}/ —
// the version level pins to the host build's registry version, exactly where
// discovery scans. When cartridgeJSON is non-nil, also writes it plus an
// executable `entry` binary so ReadCartridgeJsonFromDir accepts the directory
// and discovery reaches its own identity checks.
func installFixture(t *testing.T, root, slug, channelFolder, name, version string, cartridgeJSON *string, entry string) {
	t.Helper()
	dir := filepath.Join(root, slug, fmt.Sprintf("v%d", CartridgeRegistryVersion), channelFolder, name, version)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	if cartridgeJSON != nil {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "cartridge.json"), []byte(*cartridgeJSON), 0o644))
		entryPath := filepath.Join(dir, entry)
		require.NoError(t, os.WriteFile(entryPath, []byte("#!/bin/sh\nexit 0\n"), 0o755))
	}
}

func devCartridgeJSON(channel string, fabricManifestVersion uint32) string {
	return `{"name":"cart","version":"1.0.0","channel":"` + channel +
		`","registry_url":null,"entry":"cart","installed_at":"2024-01-01T00:00:00Z","fabric_manifest_version":` +
		strconv.FormatUint(uint64(fabricManifestVersion), 10) + `}`
}

func expectIncompatible(t *testing.T, out []DiscoveredCartridge, kind CartridgeAttachmentErrorKind) {
	t.Helper()
	require.Len(t, out, 1, "expected exactly one discovered entry")
	require.Equal(t, DiscoveredCartridgeIncompatible, out[0].Kind, "expected an Incompatible classification")
	require.NotNil(t, out[0].Error)
	assert.Equal(t, kind, out[0].Error.Kind, "wrong attachment-error kind: %s", out[0].Error.Message)
}

func registryCartridgeJSON(url, channel string, fmv uint32) string {
	return `{"name":"cart","version":"1.0.0","channel":"` + channel +
		`","registry_url":"` + url + `","entry":"cart","installed_at":"2024-01-01T00:00:00Z","fabric_manifest_version":` +
		strconv.FormatUint(uint64(fmv), 10) + `}`
}

// TEST90: Absent scan root yields empty roster
func Test0090_absent_scan_root_yields_empty_roster(t *testing.T) {
	root := t.TempDir()
	out, err := DiscoverCartridges(filepath.Join(root, "does-not-exist"), nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	assert.Empty(t, out, "no install tree must be an empty roster, not an error")
}

// TEST91: Missing cartridge json is manifest invalid
func Test0091_missing_cartridge_json_is_manifest_invalid(t *testing.T) {
	root := t.TempDir()
	installFixture(t, root, "dev", "nightly", "cart", "1.0.0", nil, "cart")
	out, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	expectIncompatible(t, out, CartridgeAttachmentErrorKindManifestInvalid)
}

// TEST92: Channel mismatch is a misplaced install
func Test0092_channel_mismatch_is_misplaced(t *testing.T) {
	root := t.TempDir()
	// Declares release but lives under nightly/ — host is nightly.
	json := devCartridgeJSON("release", 1)
	installFixture(t, root, "dev", "nightly", "cart", "1.0.0", &json, "cart")
	out, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	expectIncompatible(t, out, CartridgeAttachmentErrorKindMisplaced)
}

// TEST94: Fabric manifest mismatch is flagged
func Test0094_fabric_manifest_mismatch_is_flagged(t *testing.T) {
	root := t.TempDir()
	json := devCartridgeJSON("nightly", 999)
	installFixture(t, root, "dev", "nightly", "cart", "1.0.0", &json, "cart")
	out, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	expectIncompatible(t, out, CartridgeAttachmentErrorKindFabricManifestVersionMismatch)
}

// TEST1907: a cartridge's installed version is its newest, dotted numbers
// compared as numbers: 1.174.414 is newer than 1.99.0, though it sorts before
// it as text. Discovery shows that version, and a run uses it.
func Test1907_the_newest_version_is_chosen_by_number_not_text(t *testing.T) {
	dirs := []string{}
	for _, v := range []string{"1.99.0", "1.174.414", "1.9.12", "1.174.9"} {
		dirs = append(dirs, filepath.Join("cart", v))
	}
	assert.Equal(t, filepath.Join("cart", "1.174.414"), NewestVersionDir(dirs))
	assert.Equal(t, "", NewestVersionDir(nil))

	root := t.TempDir()
	for _, installed := range []struct {
		version  string
		manifest uint32
	}{{"1.99.0", 1}, {"1.174.414", 999}} {
		json := `{"name":"cart","version":"` + installed.version +
			`","channel":"nightly","registry_url":null,"entry":"cart","installed_at":"2024-01-01T00:00:00Z","fabric_manifest_version":` +
			strconv.FormatUint(uint64(installed.manifest), 10) + `}`
		installFixture(t, root, "dev", "nightly", "cart", installed.version, &json, "cart")
	}
	out, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	// 1.174.414 is the one shown, and it is stamped for another manifest, so
	// the cartridge is refused rather than 1.99.0 being probed.
	expectIncompatible(t, out, CartridgeAttachmentErrorKindFabricManifestVersionMismatch)
	assert.Equal(t, "1.174.414", out[0].Version)
}

// TEST7501: of a registry cartridge's versions a host takes the newest built for
// its own fabric manifest, whatever lies beside it, so hosts of two manifests
// share a folder; where all are for other manifests it shows the newest, as in
// need of an update.
func Test7501_a_host_takes_the_newest_version_of_its_own_manifest(t *testing.T) {
	shown := func(manifests map[string]uint32) DiscoveredCartridge {
		root := t.TempDir()
		storeTestCharter(t, root, testCartridgesSlug, cartridgesCharter(testCartridgesAnchor, testCartridgesSlug))
		for version, manifest := range manifests {
			json := strings.Replace(registryCartridgeJSON(testCartridgesAnchor, "nightly", manifest),
				`"version":"1.0.0"`, `"version":"`+version+`"`, 1)
			installFixture(t, root, testCartridgesSlug, "nightly", "cart", version, &json, "cart")
		}
		out, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
		require.NoError(t, err)
		require.Len(t, out, 1)
		return out[0]
	}
	// The fixture is no cartridge that answers, so one that is taken gets as
	// far as its probe.
	own := shown(map[string]uint32{"1.98.0": 1, "1.99.0": 1, "1.174.414": 2})
	assert.Equal(t, "1.99.0", own.Version)
	assert.Equal(t, CartridgeAttachmentErrorKindHandshakeFailed, own.Error.Kind)
	other := shown(map[string]uint32{"1.99.0": 2, "1.174.414": 3})
	assert.Equal(t, "1.174.414", other.Version)
	assert.Equal(t, CartridgeAttachmentErrorKindFabricManifestVersionMismatch, other.Error.Kind)
	assert.True(t, strings.HasSuffix(other.Error.Message, "It needs an update from its registry."))
}

// TEST1908: a cartridge stamped for another fabric manifest is refused naming
// it, its version, its manifest and the host's, with the remedy that fits
// where it came from: a registry install needs an update, a dev cartridge
// rebuilt, and a bundled one means the build is wrong.
func Test1908_a_manifest_refusal_names_both_manifests_and_the_remedy(t *testing.T) {
	terms := AttachTerms{
		Channel:               CartridgeChannelRelease,
		FabricManifestVersion: 13,
		Bundle:                NoBundle("no bundle here"),
	}
	anchor := "https://registry.example/cartridges"
	stamped := func(from *CartridgeInstallSource, registry *string, manifest uint32) *CartridgeJson {
		return &CartridgeJson{
			Name:                  "imagecartridge",
			Version:               "1.174.414",
			Channel:               string(CartridgeChannelRelease),
			RegistryURL:           registry,
			Entry:                 "imagecartridge",
			InstalledAt:           "2024-01-01T00:00:00Z",
			InstalledFrom:         from,
			FabricManifestVersion: manifest,
		}
	}
	source := func(s CartridgeInstallSource) *CartridgeInstallSource { return &s }
	recorded, refusal := CartridgeAdmission(stamped(source(CartridgeInstallSourceRegistry), &anchor, 13), terms)
	assert.Nil(t, refusal)
	assert.Nil(t, recorded, "a registry install is probed, not admitted from a record")

	refused := func(from *CartridgeInstallSource, registry *string) *Refusal {
		_, r := CartridgeAdmission(stamped(from, registry, 12), terms)
		require.NotNil(t, r, "stamped for 12, refused by a host at 13")
		return r
	}
	installed := refused(source(CartridgeInstallSourceRegistry), &anchor)
	assert.Equal(t, CartridgeAttachmentErrorKindFabricManifestVersionMismatch, installed.Kind)
	assert.Equal(t,
		"imagecartridge 1.174.414 was installed for fabric manifest 12, and this host reads "+
			"fabric manifest 13. It needs an update from its registry.",
		installed.Message)
	// Provenance other than `bundle` carries no meaning: a registry_url is
	// what makes it a registry install.
	assert.Equal(t, installed, refused(nil, &anchor))
	rebuild := "Rebuild it with MFR_FABRIC_MANIFEST_VERSION=13 and install it again."
	assert.True(t, strings.HasSuffix(refused(source(CartridgeInstallSourceDev), nil).Message, rebuild))
	assert.True(t, strings.HasSuffix(refused(nil, nil).Message, rebuild))
	assert.True(t, strings.HasSuffix(refused(source(CartridgeInstallSourceBundle), &anchor).Message,
		"its bundle holds a cartridge for another fabric manifest."))
}

// TEST120: Registry url under dev slug is rejected
func Test0120_registry_url_under_dev_slug_is_rejected(t *testing.T) {
	root := t.TempDir()
	// A non-null registry_url placed under the reserved dev folder violates the
	// charter rule — ReadCartridgeJsonFromDir rejects it as a bad install
	// context (Misplaced), surfaced + logged, never hosted.
	json := `{"name":"cart","version":"1.0.0","channel":"nightly","registry_url":"https://registry.example/cartridges","entry":"cart","installed_at":"2024-01-01T00:00:00Z","fabric_manifest_version":1}`
	installFixture(t, root, "dev", "nightly", "cart", "1.0.0", &json, "cart")
	out, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	expectIncompatible(t, out, CartridgeAttachmentErrorKindMisplaced)
}

// TEST1875: scan-all — a chartered registry folder AND the dev slot present
// on disk are BOTH scanned, regardless of the host's own baked registry. The
// dev cartridge (null registry under dev/) and the registry cartridge (its url
// the anchor of its folder's charter) each reach their probe. Both fixtures
// lack a real bifaci binary, so both end at HandshakeFailed — proving
// discovery REACHED them (was not filtered out by a registry pin), which is
// the behavior under test. A registry-pin rejection would instead surface
// Misplaced and never probe.
func Test1875_scan_all_reaches_both_dev_and_registry_slugs(t *testing.T) {
	root := t.TempDir()
	storeTestCharter(t, root, testCartridgesSlug, cartridgesCharter(testCartridgesAnchor, testCartridgesSlug))
	url := testCartridgesAnchor
	rslug := testCartridgesSlug
	other := "https://other.example.com/cartridges"
	// Host baked for a DIFFERENT registry than the on-disk registry cartridge.
	host := nightlyDevIdentity()
	host.RegistryURL = &other
	devJSON := strings.Replace(devCartridgeJSON("nightly", 1), `"name":"cart"`, `"name":"devcart"`, 1)
	installFixture(t, root, "dev", "nightly", "devcart", "1.0.0", &devJSON, "cart")
	regJSON := strings.Replace(registryCartridgeJSON(url, "nightly", 1), `"name":"cart"`, `"name":"regcart"`, 1)
	installFixture(t, root, rslug, "nightly", "regcart", "1.0.0", &regJSON, "cart")

	out, err := DiscoverCartridges(root, host, OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	require.Len(t, out, 2, "both slugs must be scanned, got: %+v", out)
	for _, c := range out {
		require.Equal(t, DiscoveredCartridgeIncompatible, c.Kind, "expected probe-stage Incompatible, got %+v", c)
		require.NotNil(t, c.Error)
		assert.Equal(t, CartridgeAttachmentErrorKindHandshakeFailed, c.Error.Kind,
			"both reached the probe (not registry-pin-rejected): %s", c.Error.Message)
	}
}

// TEST1876: only the host's channel subtree is scanned. A cartridge under a slug's `release/` folder is invisible to a nightly host even though the slug folder is present (its `nightly/` subtree is absent).
func Test1876_other_channel_subtree_is_skipped(t *testing.T) {
	root := t.TempDir()
	storeTestCharter(t, root, testCartridgesSlug, cartridgesCharter(testCartridgesAnchor, testCartridgesSlug))
	url := testCartridgesAnchor
	rslug := testCartridgesSlug
	regJSON := registryCartridgeJSON(url, "release", 1)
	installFixture(t, root, rslug, "release", "regcart", "1.0.0", &regJSON, "cart")

	out, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	assert.Empty(t, out, "a release-only slug must be invisible to a nightly host, got: %+v", out)
}

// TEST1877: a registry cartridge hand-copied into the folder of ANOTHER
// registry fails the charter rule (Misplaced) — scan-all does not mean
// "accept anywhere", placement must still be self-consistent.
func Test1877_registry_cartridge_under_wrong_slug_is_bad_install(t *testing.T) {
	root := t.TempDir()
	storeTestCharter(t, root, testCartridgesSlug, cartridgesCharter(testCartridgesAnchor, testCartridgesSlug))
	json := registryCartridgeJSON("https://somewhere-else.example/cartridges", "nightly", 1)
	installFixture(t, root, testCartridgesSlug, "nightly", "cart", "1.0.0", &json, "cart")

	out, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	expectIncompatible(t, out, CartridgeAttachmentErrorKindMisplaced)
}

// TEST12923: a registry folder is what its stored charter proves, never what
// its name says. The same cartridge, recording the same anchor, is misplaced
// in a folder with no charter and in a folder whose charter is stored under
// another name; it reaches its probe only in the folder its charter names.
func Test12923_a_registry_folder_is_proven_by_its_charter_not_its_name(t *testing.T) {
	json := registryCartridgeJSON(testCartridgesAnchor, "nightly", 1)

	// A folder named for the registry, holding no charter.
	unchartered := t.TempDir()
	installFixture(t, unchartered, testCartridgesSlug, "nightly", "cart", "1.0.0", &json, "cart")
	out, err := DiscoverCartridges(unchartered, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	expectIncompatible(t, out, CartridgeAttachmentErrorKindMisplaced)
	assert.Contains(t, out[0].Error.Message, "no charter that reads")

	// The registry's charter, stored in a folder of another name.
	renamed := t.TempDir()
	storeTestCharter(t, renamed, "cartridges.example.com", cartridgesCharter(testCartridgesAnchor, testCartridgesSlug))
	installFixture(t, renamed, "cartridges.example.com", "nightly", "cart", "1.0.0", &json, "cart")
	out, err = DiscoverCartridges(renamed, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	expectIncompatible(t, out, CartridgeAttachmentErrorKindMisplaced)

	// Its charter, in the folder the charter names: placement holds, and
	// discovery goes on to probe the (fake) binary.
	placed := t.TempDir()
	storeTestCharter(t, placed, testCartridgesSlug, cartridgesCharter(testCartridgesAnchor, testCartridgesSlug))
	installFixture(t, placed, testCartridgesSlug, "nightly", "cart", "1.0.0", &json, "cart")
	out, err = DiscoverCartridges(placed, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	expectIncompatible(t, out, CartridgeAttachmentErrorKindHandshakeFailed)
}

// bundledCartridgeJSON is the cartridge.json of a bundled cartridge in the dev
// slot: placement is self-consistent (null registry → dev slug), so it passes
// every earlier check and reaches the bundled-integrity gate.
func bundledCartridgeJSON() string {
	return `{"name":"cart","version":"1.0.0","channel":"nightly","registry_url":null,"entry":"cart","installed_at":"2024-01-01T00:00:00Z","installed_from":"bundle","fabric_manifest_version":1}`
}

// TEST1878: a bundled cartridge in a root that proves nothing is refused — on
// every platform.
//
// This is the check macOS did not have. The old rule was platform-split: Linux
// and Windows verified a baked content hash and macOS verified nothing of ours,
// trusting Gatekeeper instead — so this test skipped itself on darwin. It runs
// everywhere now because the guard does.
func Test1878_a_bundled_cartridge_is_refused_where_nothing_proves_it(t *testing.T) {
	root := t.TempDir()
	json := bundledCartridgeJSON()
	installFixture(t, root, "dev", "nightly", "cart", "1.0.0", &json, "cart")

	out, err := DiscoverCartridges(root, nightlyDevIdentity(), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	expectIncompatible(t, out, CartridgeAttachmentErrorKindMisplaced)
	require.NotNil(t, out[0].Error)
	assert.Contains(t, out[0].Error.Message, "bundled cartridge integrity",
		"message should name the bundled-integrity failure: %s", out[0].Error.Message)
}

// recordedCapGroups are the cap groups a build recorded for the fixture
// cartridge: one cap, which discovery must hand back as recorded.
func recordedCapGroups(t *testing.T) []CapGroup {
	t.Helper()
	identity, err := urn.NewCapUrnFromString(standard.CapIdentity)
	require.NoError(t, err)
	return []CapGroup{{
		Name: "cart",
		Caps: []cap.Cap{*cap.NewCap(identity, "Identity", []string{"identity"})},
	}}
}

// recordedManifest is a manifest recording the fixture cartridge at sha256,
// built for fabric manifest version fabricManifestVersion, advertising
// capGroups.
func recordedManifest(sha256 string, fabricManifestVersion uint32, capGroups []CapGroup) BundleManifest {
	return NewBundleManifest("dev", []BundledCartridge{{
		Name:                  "cart",
		Version:               "1.0.0",
		Channel:               "nightly",
		SHA256:                sha256,
		FabricManifestVersion: fabricManifestVersion,
		CapGroups:             capGroups,
	}})
}

// installUnstartableBundled lays down the bundled fixture cartridge with an
// entry point that cannot be started on any platform: marked executable, as an
// installed entry point must be, and not a program. A discovery that started it
// would end at HandshakeFailed.
func installUnstartableBundled(t *testing.T, root string) string {
	t.Helper()
	dir := filepath.Join(root, "dev", fmt.Sprintf("v%d", CartridgeRegistryVersion), "nightly", "cart", "1.0.0")
	require.NoError(t, os.MkdirAll(dir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "cartridge.json"), []byte(bundledCartridgeJSON()), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "cart"), []byte("not a program"), 0o755))
	return dir
}

// TEST1928: a bundled cartridge is admitted exactly when the manifest records
// it, and refused, before anything runs, when it does not.
//
// The other half of TEST1878, and the one that proves the gate is a real check
// rather than a refusal of everything: the same tree, the same cartridge, and
// the only difference is what the build recorded about it.
func Test1928_a_bundled_cartridge_passes_exactly_when_the_manifest_records_it(t *testing.T) {
	root := t.TempDir()
	installUnstartableBundled(t, root)

	out, err := DiscoverCartridges(root, bundledIdentity(recordedManifest(strings.Repeat("a", 64), 1, recordedCapGroups(t))), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	require.Len(t, out, 1)
	assert.Equal(t, DiscoveredCartridgeDirectory, out[0].Kind,
		"a recorded bundled cartridge must be admitted: %+v", out[0])

	// Recorded under another name: this build ships a cartridge it did not
	// record.
	other := recordedManifest(strings.Repeat("a", 64), 1, recordedCapGroups(t))
	other.Cartridges[0].Name = "other"
	out, err = DiscoverCartridges(root, bundledIdentity(other), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	expectIncompatible(t, out, CartridgeAttachmentErrorKindMisplaced)
	assert.Contains(t, out[0].Error.Message, "bundled cartridge integrity",
		"a cartridge the manifest does not record must be refused: %s", out[0].Error.Message)
}

// TEST1931: discovering a bundle neither starts nor hashes a cartridge: its
// caps and its content hash are the ones the signed manifest records.
//
// The entry point cannot be started, so a discovery that probed it would
// report HandshakeFailed; and the recorded hash is not the directory's, so a
// discovery that hashed it would refuse it. The hash is held to the directory
// when a host starts the cartridge (TEST1962's half).
func Test1931_bundled_discovery_reads_the_manifest_and_starts_nothing(t *testing.T) {
	root := t.TempDir()
	dir := installUnstartableBundled(t, root)
	recorded := recordedCapGroups(t)

	out, err := DiscoverCartridges(root, bundledIdentity(recordedManifest(strings.Repeat("f", 64), 1, recorded)), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	require.Len(t, out, 1)
	require.Equal(t, DiscoveredCartridgeDirectory, out[0].Kind,
		"expected the bundled cartridge admitted from its manifest, got %+v", out[0])
	assert.Equal(t, recorded, out[0].CapGroups, "the caps must be the recorded ones")
	assert.True(t, out[0].Bundled)
	assert.Equal(t, strings.Repeat("f", 64), out[0].Sha256, "a bundled cartridge carries the hash its build recorded")
	assert.Equal(t, dir, out[0].VersionDir)
	assert.Equal(t, filepath.Join(dir, "cart"), out[0].EntryPoint)
	assert.Nil(t, out[0].Error)
}

// TEST1932: a bundled cartridge whose build recorded another fabric manifest
// version is refused as built for another fabric, without being started.
//
// Its cartridge.json says the host's version; the signed record says
// otherwise, and the signed record is what discovery believes, since
// cartridge.json is outside the hash.
func Test1932_a_bundled_cartridge_built_for_another_fabric_is_refused_unstarted(t *testing.T) {
	root := t.TempDir()
	installUnstartableBundled(t, root)

	out, err := DiscoverCartridges(root, bundledIdentity(recordedManifest(strings.Repeat("a", 64), 2, recordedCapGroups(t))), OpenPolicy{}, NewGreetings())
	require.NoError(t, err)
	expectIncompatible(t, out, CartridgeAttachmentErrorKindFabricManifestVersionMismatch)
	assert.Contains(t, out[0].Error.Message, "was built for fabric manifest 2, as its build's signed bundle manifest records", out[0].Error.Message)
}

// TEST25063: discovery ends with a cartridge that is alive and never greets: it
// is stopped at the limit and says so. Several are waited for together, not one
// after another, and the others are found all the same. Nor does discovery wait
// for a process a cartridge left behind that holds its output, whether the
// cartridge failed or greeted.
func Test25063_cartridges_that_never_greet_do_not_hold_discovery_up(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the stand-ins are shell scripts")
	}
	root := t.TempDir()
	place := func(name, does string) {
		cartridgeJSON := strings.Replace(devCartridgeJSON("nightly", 1), `"name":"cart"`, fmt.Sprintf(`"name":%q`, name), 1)
		installFixture(t, root, "dev", "nightly", name, "1.0.0", &cartridgeJSON, "cart")
		entry := filepath.Join(root, "dev", fmt.Sprintf("v%d", CartridgeRegistryVersion), "nightly", name, "1.0.0", "cart")
		require.NoError(t, os.WriteFile(entry, []byte("#!/bin/sh\n"+does+"\n"), 0o755))
	}
	silent := map[string]bool{"silent-a": true, "silent-b": true, "silent-c": true, "silent-d": true}
	for name := range silent {
		place(name, "exec sleep 300")
	}
	place("ends", "exit 3")
	place("stubborn", "trap '' TERM INT HUP\nwhile :; do sleep 1; done")
	silent["stubborn"] = true
	// Each leaves a process that has left its group, so that nothing ends it.
	place("leaves-out", "echo it is broken >&2\n"+escapes+" sleep 30 2>/dev/null </dev/null &\nexec sleep 30")
	silent["leaves-out"] = true
	place("leaves-err", "echo it is broken >&2\n"+escapes+" sleep 30 >/dev/null </dev/null &\nexit 3")
	place("greets", "")
	greets := filepath.Join(root, "dev", fmt.Sprintf("v%d", CartridgeRegistryVersion), "nightly", "greets", "1.0.0")
	placeStandIn(t, greets, escapes+" sleep 30 >/dev/null </dev/null &\nsleep 30 >/dev/null </dev/null &\necho $! > '"+greets+".child'", "serves")

	limit := 2 * time.Second
	began := time.Now()
	found, err := discoverWithin(root, nightlyDevIdentity(), OpenPolicy{}, NewGreetings(), limit)
	require.NoError(t, err)
	assert.Less(t, time.Since(began), 3*limit, "waited for together")
	require.Len(t, found, 9)
	for _, cartridge := range found {
		if cartridge.Id == "greets" {
			assert.Nil(t, cartridge.Error)
			continue
		}
		if strings.HasPrefix(cartridge.Id, "leaves-") {
			assert.Contains(t, cartridge.Error.Message, "it is broken", "what it wrote is still said")
		}
		require.NotNil(t, cartridge.Error, "none of them runs: %s", cartridge.Id)
		assert.Equal(t, CartridgeAttachmentErrorKindHandshakeFailed, cartridge.Error.Kind)
		stopped := strings.Contains(cartridge.Error.Message, "did not greet its host within 2 s, so it was stopped")
		assert.Equal(t, silent[cartridge.Id], stopped, "%s: %s", cartridge.Id, cartridge.Error.Message)
	}
	requireEnded(t, greets+".child")
}

// escapes starts a program outside the process group it is called in, where the
// system has the command for it.
const escapes = "$(command -v setsid)"

// requireEnded waits until the process whose id a file holds has ended.
func requireEnded(t *testing.T, file string) {
	t.Helper()
	said, err := os.ReadFile(file)
	require.NoError(t, err)
	child := strings.TrimSpace(string(said))
	require.Eventually(t, func() bool {
		return exec.Command("sh", "-c", "kill -0 "+child+" 2>/dev/null && ! ps -o stat= -p "+child+" | grep -q Z").Run() != nil
	}, 5*time.Second, 20*time.Millisecond, "what a cartridge left in its group ends with it")
}
