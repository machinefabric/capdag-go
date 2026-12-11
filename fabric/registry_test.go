package fabric

// Tests for the unified fabric registry.
//
// These moved here from `cap` and `media` when the two split registries became
// one: the numbers are unchanged, because the behavior they assert is. A test
// that exercises NOTATION-level alias handling stayed in `machine`, where the
// notation lives.

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/machinefabric/capdag-go/bifaci"
	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/media"
	"github.com/machinefabric/capdag-go/urn"
)

// TEST0123: Cap exists
func Test0123_CapExists(t *testing.T) {
	registry := NewForTest()

	// Absent from the manifest ⇒ does not exist, and that is not an error.
	exists, err := registry.CapExists(regTestUrn("nonexistent;target=fake"))
	require.NoError(t, err)
	assert.False(t, exists)

	// Present in the cache ⇒ exists, with no network involved.
	seeded := regTestUrn("seeded;target=real")
	registry.AddCapsToCache([]*cap.Cap{
		buildCap(seeded, "Seeded", []string{"media:enc=utf8"}, "media:enc=utf8")})
	exists, err = registry.CapExists(seeded)
	require.NoError(t, err)
	assert.True(t, exists)
}

// Per-cap URL construction. The new scheme uses /caps/<sha256>,
// where the hash is computed over the canonical URN's UTF-8 bytes.
// buildRegistryURL replicates the construction logic from fetchFromRegistry.

// TEST138: Test parsing registry JSON with stdin args verifies stdin media URN extraction

// TEST138: Test parsing registry JSON with stdin args verifies stdin media URN extraction

// TEST138: Test parsing registry JSON with stdin args verifies stdin media URN extraction
func Test138_parse_registry_json_with_stdin(t *testing.T) {
	// JSON with stdin args - means cap accepts stdin of specified media type
	jsonData := `{"urn":"cap:in=\"media:document;ext=pdf\";disbind;out=\"media:enc=utf8;page\"","aliases":["disbind"],"title":"Disbind PDF","args":[{"media_urn":"media:document;ext=pdf","required":true,"sources":[{"stdin":"media:document;ext=pdf"}],"name":"input"}],"outputs":[{"media_urn":"media:enc=utf8;page","name":"output","output_description":"output"}]}`

	var registryResp cap.RegistryCapResponse
	err := json.Unmarshal([]byte(jsonData), &registryResp)
	require.NoError(t, err, "Failed to parse JSON")

	cap, err := registryResp.ToCap()
	require.NoError(t, err)
	assert.Equal(t, "Disbind PDF", cap.Title)
	assert.True(t, cap.AcceptsStdin())
	stdinUrn := cap.GetStdinMediaUrn()
	require.NotNil(t, stdinUrn)
	assert.Equal(t, "media:document;ext=pdf", *stdinUrn)
}

// TEST141: URL has the right shape — protocol, host, /caps/ prefix, 64 hex chars, no extension.

// TEST141: URL has the right shape — protocol, host, /caps/ prefix, 64 hex chars, no extension.

// TEST141: URL has the right shape — protocol, host, /caps/ prefix, 64 hex chars, no extension.
func Test141_per_cap_url_shape(t *testing.T) {
	registryURL := buildRegistryURL(`cap:in=media:listing-id;use-grinder;out=media:task;id`)

	parsed, err := url.Parse(registryURL)
	require.NoError(t, err, "Generated URL must be valid")
	assert.True(t, strings.HasPrefix(parsed.Path, "/caps/"))
	hashPart, defver, found := strings.Cut(strings.TrimPrefix(parsed.Path, "/caps/"), "/")
	require.True(t, found, "the URL is /caps/<hash>/<defver>.json: %s", registryURL)
	assert.Len(t, hashPart, 64, "SHA-256 hex digest is 64 characters")
	assert.Equal(t, "1.json", defver, "the defver is the last segment")
}

// TEST142: Different tag orders normalise to the same URL — the canonicaliser strips the variation before hashing.

// TEST142: Different tag orders normalise to the same URL — the canonicaliser strips the variation before hashing.

// TEST142: Different tag orders normalise to the same URL — the canonicaliser strips the variation before hashing.
func Test142_normalize_handles_different_tag_orders(t *testing.T) {
	urn1 := `cap:test;in="media:string";out="media:object"`
	urn2 := `cap:in="media:string";out="media:object";test`

	url1 := buildRegistryURL(urn1)
	url2 := buildRegistryURL(urn2)

	assert.Equal(t, url1, url2, "Different tag orders should produce the same URL")
}

// TEST143: Default config points at https://fabric.capdag.com/ unless overridden by CDG_FABRIC_REGISTRY_URL.

// TEST143: Default config points at https://fabric.capdag.com/ unless overridden by CDG_FABRIC_REGISTRY_URL.

// TEST143: Default config points at https://fabric.capdag.com/ unless overridden by CDG_FABRIC_REGISTRY_URL.
func Test143_default_config(t *testing.T) {
	config := DefaultConfig()
	if anchor := os.Getenv("CDG_FABRIC_REGISTRY_URL"); anchor != "" {
		assert.Equal(t, anchor, config.Anchor, "the anchor is the environment's")
	} else {
		assert.Equal(t, "https://fabric.capdag.com", config.Anchor, "the default anchor is the production fabric")
	}
}

// TEST144: Test custom registry URL updates the anchor, which is all a client is told
func Test144_custom_registry_url(t *testing.T) {
	config := DefaultConfig().WithAnchor("https://localhost:8888")
	assert.Equal(t, "https://localhost:8888", config.Anchor)
}

// TEST147: Test registry for test with custom config creates registry with specified URLs
func Test147_registry_for_test_with_config(t *testing.T) {
	registry := NewForTestWithConfig(DefaultConfig().WithAnchor("https://example.test/registry"))
	assert.Equal(t, "https://example.test/registry", registry.Config().Anchor)
	assert.Equal(t, "https://example.test/registry", registry.Charter().Anchor)
}

// TEST908: cached caps remain accessible while offline; an UNCACHED one is a
// hard network-blocked error rather than a silent miss, so a caller can tell
// "not in the fabric" from "we refused to look".

// TEST614: Verify registry creation succeeds and cache directory exists

// TEST614: Verify registry creation succeeds and cache directory exists
func Test614_registry_creation(t *testing.T) {
	registry := NewForTest()
	assert.NotNil(t, registry)
	assert.DirExists(t, registry.CacheDir())
	// The identity cap is mandatory in every capability set, so a freshly
	// constructed registry already answers for it.
	_, err := registry.GetCachedCap("cap:effect=none")
	assert.NoError(t, err, "a new registry must carry the mandatory identity cap")
}

// TEST136 (deleted): exercised the private `cacheKey` method on
// the unified FabricRegistry. The on-disk cache filename scheme is
// an implementation detail of the persistence layer; equivalent
// observable behavior — that two equivalent URNs land in the same
// cache slot — is covered by Test140 (`same_cap_different_spellings_same_url`).
// Rust and Python dropped this; this deletion keeps the Go mirror
// in parity.

// TEST908: cached caps remain accessible while offline; an UNCACHED one is a
// hard network-blocked error rather than a silent miss, so a caller can tell
// "not in the fabric" from "we refused to look".

// TEST908: cached caps remain accessible while offline; an UNCACHED one is a
// hard network-blocked error rather than a silent miss, so a caller can tell
// "not in the fabric" from "we refused to look".
func Test908_cached_caps_accessible_when_offline(t *testing.T) {
	registry := NewForTest()
	seeded := regTestUrn("offline-seeded;target=real")
	registry.AddCapsToCache([]*cap.Cap{
		buildCap(seeded, "Seeded", []string{"media:enc=utf8"}, "media:enc=utf8")})

	registry.SetOffline(true)

	got, err := registry.GetCap(seeded)
	require.NoError(t, err, "a cached cap must stay readable while offline")
	// Compare canonical forms: the fixture writes the URN in source order and
	// the registry keys on the canonicalized spelling.
	canonical, cerr := NormalizeCapURN(seeded)
	require.NoError(t, cerr)
	assert.Equal(t, canonical, got.Urn.String())

	_, err = registry.GetCap(regTestUrn("offline-absent;target=fake"))
	require.Error(t, err)
	assert.True(t, IsNotFound(err) || kindOf(err) == ErrNetworkBlocked,
		"an uncached cap while offline must fail explicitly, got %v", err)
}

// Test1887: the Manifest type round-trips an `aliases` map.

// Test1887: the Manifest type round-trips an `aliases` map.
func Test1887_ManifestSerdeRoundTripsAliases(t *testing.T) {
	body := `{"version":1,"previous":0,"caps":{},"media":{},"aliases":{"pdf2text":3,"jsondoc":1},"dims":{}}`
	var m media.Manifest
	require.NoError(t, json.Unmarshal([]byte(body), &m))
	assert.Equal(t, uint32(3), m.Aliases["pdf2text"])
	assert.Equal(t, uint32(1), m.Aliases["jsondoc"])

	out, err := json.Marshal(&m)
	require.NoError(t, err)
	var back map[string]any
	require.NoError(t, json.Unmarshal(out, &back))
	aliases := back["aliases"].(map[string]any)
	assert.Equal(t, float64(3), aliases["pdf2text"])
	assert.Equal(t, float64(1), aliases["jsondoc"])
}

// TEST0123: Cap exists

// TEST1888: resolve_alias returns the alias target untyped. Seeding a media alias and resolving it yields the media URN; a malformed alias name is rejected before any lookup.
func Test1888_ResolveAliasReturnsTarget(t *testing.T) {
	reg := NewForTest()
	if err := reg.InsertCachedAliasForTest(media.StoredAlias{Name: "jsondoc", Target: "media:enc=utf8;fmt=json;record", Version: 1}); err != nil {
		panic(err)
	}

	target, err := reg.ResolveAlias("jsondoc")
	require.NoError(t, err)
	assert.Equal(t, "media:enc=utf8;fmt=json;record", target)

	target, err = reg.ResolveAlias("JSONDoc")
	require.NoError(t, err)
	assert.Equal(t, "media:enc=utf8;fmt=json;record", target)

	_, err = reg.ResolveAlias("bad:name")
	assert.Error(t, err)
}

// Test1889: resolve alias typed enforces the expected kind.

// Test1889: resolve alias typed enforces the expected kind.

// Test1889: resolve alias typed enforces the expected kind.
func Test1889_ResolveAliasTypedEnforcesKind(t *testing.T) {
	reg := NewForTest()
	if err := reg.InsertCachedAliasForTest(media.StoredAlias{Name: "jsondoc", Target: "media:enc=utf8;fmt=json;record", Version: 1}); err != nil {
		panic(err)
	}

	_, err := reg.ResolveAliasTyped("jsondoc", media.AliasTargetMedia)
	assert.NoError(t, err)
	_, err = reg.ResolveAliasTyped("jsondoc", "")
	assert.NoError(t, err)
	_, err = reg.ResolveAliasTyped("jsondoc", media.AliasTargetCap)
	assert.Error(t, err, "a media alias demanded as a cap must fail hard")
}

// TEST1890: get_cap accepts a cap alias and returns the aliased cap; a media alias passed to get_cap fails hard (typed boundary). This proves alias substitution AND type enforcement at the registry's cap surface.

// TEST1890: get_cap accepts a cap alias and returns the aliased cap; a media alias passed to get_cap fails hard (typed boundary). This proves alias substitution AND type enforcement at the registry's cap surface.

// TEST1890: get_cap accepts a cap alias and returns the aliased cap; a media alias passed to get_cap fails hard (typed boundary). This proves alias substitution AND type enforcement at the registry's cap surface.
func Test1890_GetCapViaAliasAndTypeMismatch(t *testing.T) {
	reg := NewForTest()
	c := buildCap(`cap:extract;in="media:document;ext=pdf";out="media:enc=utf8"`, "extract", []string{"media:document;ext=pdf"}, "media:enc=utf8")
	canonical := c.UrnString()
	reg.AddCapsToCache([]*cap.Cap{c})
	if err := reg.InsertCachedAliasForTest(media.StoredAlias{Name: "pdf2text", Target: canonical, Version: 1}); err != nil {
		panic(err)
	}

	got, err := reg.GetCap("pdf2text")
	require.NoError(t, err)
	assert.Equal(t, canonical, got.UrnString())

	if err := reg.InsertCachedAliasForTest(media.StoredAlias{Name: "jsondoc", Target: "media:enc=utf8;fmt=json;record", Version: 1}); err != nil {
		panic(err)
	}
	_, err = reg.GetCap("jsondoc")
	assert.Error(t, err, "a media alias at GetCap must fail hard")
}

// TEST1891: get_media_def accepts a media alias and returns the aliased spec; a cap alias passed to get_media_def fails hard.

// TEST1891: get_media_def accepts a media alias and returns the aliased spec; a cap alias passed to get_media_def fails hard.

// TEST1891: get_media_def accepts a media alias and returns the aliased spec; a cap alias passed to get_media_def fails hard.
func Test1891_GetMediaDefViaAliasAndTypeMismatch(t *testing.T) {
	reg := NewForTest()
	if err := reg.AddSpec(media.StoredMediaDef{Urn: "media:enc=utf8;fmt=json;record", MediaType: "application/json", Title: "JSON"}); err != nil {
		panic(err)
	}
	if err := reg.InsertCachedAliasForTest(media.StoredAlias{Name: "jsondoc", Target: "media:enc=utf8;fmt=json;record", Version: 1}); err != nil {
		panic(err)
	}

	spec, err := reg.GetMediaDef("jsondoc")
	require.NoError(t, err)
	assert.Equal(t, "media:enc=utf8;fmt=json;record", spec.Urn)

	if err := reg.InsertCachedAliasForTest(media.StoredAlias{
		Name:    "pdf2text",
		Target:  `cap:extract;in="media:document;ext=pdf";out="media:enc=utf8"`,
		Version: 1,
	}); err != nil {
		panic(err)
	}
	_, err = reg.GetMediaDef("pdf2text")
	assert.Error(t, err, "a cap alias at GetMediaDef must fail hard")
}

// TEST1892: an unknown alias name is a hard not-found, never a silent empty; unknown and malformed names are treated the same. This is the "expose issues, no fallback" contract.

// TEST1892: an unknown alias name is a hard not-found, never a silent empty; unknown and malformed names are treated the same. This is the "expose issues, no fallback" contract.

// TEST1892: an unknown alias name is a hard not-found, never a silent empty; unknown and malformed names are treated the same. This is the "expose issues, no fallback" contract.
func Test1892_UnknownAliasIsNotFound(t *testing.T) {
	reg := NewForTest()
	_, err := reg.GetAlias("nosuchalias")
	assert.Error(t, err)
	_, err = reg.AliasDefverFor("nosuchalias")
	assert.Error(t, err)
	// ResolveAliasCached answers no alias for an unknown name (and for a
	// malformed one): the manifest names neither.
	_, ok, err := reg.ResolveAliasCached("nosuchalias")
	assert.False(t, ok)
	assert.NoError(t, err)
	_, ok, err = reg.ResolveAliasCached("bad:name")
	assert.False(t, ok)
	assert.NoError(t, err)
}

// TEST0123: Cap exists

// TEST1893: a fabric's cache folder is its CHARTER's slug, and a charter
// stored there is what an offline client finds its fabric by — matched by
// anchor, never by folder name. A prod-populated cache can therefore never
// satisfy a staging lookup: two registries have two charters and two slugs,
// whatever their URLs look like.
func Test1893_CacheFolderIsTheChartersSlugAndFoundByAnchor(t *testing.T) {
	anchor := "https://registry.example/fabric"
	charter := PublisherLayoutCharter(anchor)
	charter.Slug = "example-fabric"
	charter.Locations["manifest"] = anchor + "/m/{manifest_version}"
	body, err := json.Marshal(charter)
	require.NoError(t, err)
	parsed, err := bifaci.ParseCharter(body)
	require.NoError(t, err, "the test charter has a charter's shape")

	cache := t.TempDir()
	// Another fabric's folder is beside it, with its own charter, and is not
	// taken for it; nor is a folder named like this anchor's host.
	other := PublisherLayoutCharter("https://fabric.capdag.com")
	other.Slug = "fabric.capdag.com"
	otherBody, err := json.Marshal(other)
	require.NoError(t, err)
	require.NoError(t, bifaci.StoreCharter(&bifaci.FetchedCharter{Charter: other, Body: otherBody, Signature: []byte("sig")},
		filepath.Join(cache, "fabric.capdag.com")))
	require.NoError(t, os.MkdirAll(filepath.Join(cache, "registry.example"), 0o755))
	require.NoError(t, bifaci.StoreCharter(&bifaci.FetchedCharter{Charter: parsed, Body: body, Signature: []byte("sig")},
		filepath.Join(cache, "example-fabric")))

	// No client is given: a stored charter is found without the network.
	found, err := resolveCharter(nil, cache, anchor)
	require.NoError(t, err, "the stored charter is found offline, by its anchor")
	assert.Equal(t, "example-fabric", found.Slug)
	locations, err := LocationsFromCharter(found)
	require.NoError(t, err)
	assert.Equal(t, "https://registry.example/fabric/m/11", locations.Manifest(11),
		"the manifest is where the charter says, not where a URL convention would put it")

	stored, err := resolveCharter(nil, cache, "https://fabric.capdag.com")
	require.NoError(t, err)
	assert.Equal(t, "fabric.capdag.com", stored.Slug, "each anchor finds its own charter")
}

// TEST6396: A malformed cap URN must FAIL HARD, not be passed through raw (the
// old silent fallback) and surface later as a misleading "not in manifest" /
// cache-miss. The `out` value below contains an unquoted `=`, which the cap
// grammar rejects. Against the old `if err == nil { normalized = ... }`
// fallback, normalizeCapUrn returned the raw string and GetCap then reported a
// not-found/manifest error; this test asserts the truthful parse error and that
// no path panics on a bad URN.

// TEST1894: selectDisplayAlias picks the SHORTEST name, ties broken
// alphabetically. This is the deterministic ordering every aliased-display
// surface relies on; a regression here silently changes which alias the whole
// UI renders. Mirrors Rust registry::test1894.

// TEST1894: selectDisplayAlias picks the SHORTEST name, ties broken
// alphabetically. This is the deterministic ordering every aliased-display
// surface relies on; a regression here silently changes which alias the whole
// UI renders. Mirrors Rust registry::test1894.

// TEST1894: selectDisplayAlias picks the SHORTEST name, ties broken
// alphabetically. This is the deterministic ordering every aliased-display
// surface relies on; a regression here silently changes which alias the whole
// UI renders. Mirrors Rust registry::test1894.
func Test1894_SelectDisplayAliasOrdering(t *testing.T) {
	// Shorter wins over longer regardless of alphabetical order.
	got, ok := SelectDisplayAlias([]string{"png-image", "png", "image-png"})
	require.True(t, ok)
	assert.Equal(t, "png", got)

	// Equal length → alphabetical (a09 < a16).
	got, ok = SelectDisplayAlias([]string{"a16", "a09", "a12"})
	require.True(t, ok)
	assert.Equal(t, "a09", got)

	// Single candidate returns itself.
	got, ok = SelectDisplayAlias([]string{"solo"})
	require.True(t, ok)
	assert.Equal(t, "solo", got)

	// Empty set → not found.
	_, ok = SelectDisplayAlias(nil)
	assert.False(t, ok)
}

// TEST1895: DisplayAliasForURN reverse-resolves a URN to its display alias.
// Proves: (1) the shortest-then-alphabetical winner among multiple aliases on
// the same target, (2) a NON-canonical query URN (different tag order) still
// resolves because the query is canonicalised before matching, (3) a URN with
// no alias returns not-found, (4) a non-URN string returns not-found. Mirrors
// Rust registry::test1895.

// TEST1895: DisplayAliasForURN reverse-resolves a URN to its display alias.
// Proves: (1) the shortest-then-alphabetical winner among multiple aliases on
// the same target, (2) a NON-canonical query URN (different tag order) still
// resolves because the query is canonicalised before matching, (3) a URN with
// no alias returns not-found, (4) a non-URN string returns not-found. Mirrors
// Rust registry::test1895.

// TEST1895: DisplayAliasForURN reverse-resolves a URN to its display alias.
// Proves: (1) the shortest-then-alphabetical winner among multiple aliases on
// the same target, (2) a NON-canonical query URN (different tag order) still
// resolves because the query is canonicalised before matching, (3) a URN with
// no alias returns not-found, (4) a non-URN string returns not-found. Mirrors
// Rust registry::test1895.
func Test1895_DisplayAliasForURN(t *testing.T) {
	registry := NewForTest()
	// Two aliases on the same cap target; "i2s" is shorter than "int2str".
	if err := registry.InsertCachedAliasForTest(media.StoredAlias{
		Name:    "int2str",
		Target:  `cap:coerce;in="media:integer;numeric";out="media:enc=utf8"`,
		Version: 1,
	}); err != nil {
		panic(err)
	}
	if err := registry.InsertCachedAliasForTest(media.StoredAlias{
		Name:    "i2s",
		Target:  `cap:coerce;in="media:integer;numeric";out="media:enc=utf8"`,
		Version: 1,
	}); err != nil {
		panic(err)
	}
	// A media alias too.
	if err := registry.InsertCachedAliasForTest(media.StoredAlias{
		Name:    "json",
		Target:  "media:enc=utf8;fmt=json;record",
		Version: 1,
	}); err != nil {
		panic(err)
	}

	// Canonical query → shortest alias wins.
	got, ok := registry.DisplayAliasForURN(`cap:coerce;in="media:integer;numeric";out="media:enc=utf8"`)
	require.True(t, ok)
	assert.Equal(t, "i2s", got)

	// NON-canonical query (media tags reordered): must still resolve via
	// canonicalisation. media:record;fmt=json;enc=utf8 canonicalises to
	// media:enc=utf8;fmt=json;record.
	got, ok = registry.DisplayAliasForURN("media:record;fmt=json;enc=utf8")
	require.True(t, ok)
	assert.Equal(t, "json", got)

	// A real URN with no alias → not found.
	_, ok = registry.DisplayAliasForURN("media:document;enc=utf8;ext=pdf")
	assert.False(t, ok)

	// A non-URN (no cap:/media: prefix) → not found, never a panic.
	_, ok = registry.DisplayAliasForURN("int2str")
	assert.False(t, ok)
}

// TEST1896: CachedCapAliases returns only CAP-targeted aliases as (name, target)
// pairs — media aliases are excluded. Drives the notation editor's registered-
// alias completions. Mirrors Rust registry::test1896.

// TEST1896: CachedCapAliases returns only CAP-targeted aliases as (name, target)
// pairs — media aliases are excluded. Drives the notation editor's registered-
// alias completions. Mirrors Rust registry::test1896.

// TEST1896: CachedCapAliases returns only CAP-targeted aliases as (name, target)
// pairs — media aliases are excluded. Drives the notation editor's registered-
// alias completions. Mirrors Rust registry::test1896.
func Test1896_CachedCapAliasesFiltersToCapTargets(t *testing.T) {
	registry := NewForTest()
	capTarget := `cap:coerce;in="media:integer;numeric";out="media:enc=utf8"`
	if err := registry.InsertCachedAliasForTest(media.StoredAlias{
		Name:    "int2str",
		Target:  capTarget,
		Version: 1,
	}); err != nil {
		panic(err)
	}
	if err := registry.InsertCachedAliasForTest(media.StoredAlias{
		Name:    "json",
		Target:  "media:enc=utf8;fmt=json;record",
		Version: 1,
	}); err != nil {
		panic(err)
	}
	capAliases := registry.CachedCapAliases()
	// Only the cap alias is returned; the media alias is filtered out.
	require.Len(t, capAliases, 1, "got: %v", capAliases)
	assert.Equal(t, "int2str", capAliases[0].Name)
	assert.Equal(t, capTarget, capAliases[0].CapURN)
}

// TEST614: Verify registry creation succeeds and cache directory exists

// TEST1899: a media def published under a manifest (v >= 1) resolves to the
// VERSIONED object path `/media/<sha>/<defver>.json`, never the legacy flat
// path `/media/<sha>`. The flat path is the pre-manifest (v0) layout; a
// registry that silently runs in v0 mode fetches it and 404s every lookup
// against a versioned registry — the exact regression where a fabric-registry
// mirror defaulted its manifest version to 0. This pins both the URL rule and
// the manifest-driven defver resolution. Mirrors the Rust reference's
// test0144_media_def_resolves_to_versioned_object_path_under_manifest.

// TEST1899: a media def published under a manifest (v >= 1) resolves to the
// VERSIONED object path `/media/<sha>/<defver>.json`, never the legacy flat
// path `/media/<sha>`. The flat path is the pre-manifest (v0) layout; a
// registry that silently runs in v0 mode fetches it and 404s every lookup
// against a versioned registry — the exact regression where a fabric-registry
// mirror defaulted its manifest version to 0. This pins both the URL rule and
// the manifest-driven defver resolution. Mirrors the Rust reference's
// test0144_media_def_resolves_to_versioned_object_path_under_manifest.
func Test1899_MediaDefResolvesToVersionedObjectPathUnderManifest(t *testing.T) {
	// 1. Object-path rule: the charter's definition location, at the defver.
	locations := layoutLocations("https://fabric.example.test")
	cacheDir := "/tmp/capdag-test-cache-0144"
	mediaUrn := "media:enc=utf8;ext=md;text=prose"
	hash := sha256.Sum256([]byte(mediaUrn))
	hexHash := fmt.Sprintf("%x", hash)

	versioned, _ := definitionURLAndCachePath(cacheDir, locations, "media", mediaUrn, 1)
	assert.Equal(t, fmt.Sprintf("https://fabric.example.test/media/%s/1.json", hexHash), versioned,
		"a def at manifest defver 1 must resolve to the versioned object path")

	// 2. Manifest-driven defver: a registry pinned at v >= 1 resolves a
	// published media def to its pinned defver (versioned), never 0.
	registry := NewForTest() // pinned at manifest v1
	assert.GreaterOrEqual(t, registry.ManifestVersion(), uint32(1),
		"the production registry must be pinned at manifest v >= 1, never the legacy v0 flat-path mode")

	if err := registry.AddSpec(media.StoredMediaDef{
		Urn:        mediaUrn,
		MediaType:  "text/markdown",
		Title:      "Markdown",
		Extensions: []string{"md"},
	}); err != nil {
		panic(err)
	}
	defver, err := registry.MediaDefverFor(mediaUrn)
	require.NoError(t, err, "a published media def under a v >= 1 manifest must resolve a defver")
	assert.Equal(t, registry.ManifestVersion(), defver,
		"a published media def under a v >= 1 manifest must resolve to the pinned defver, not 0")

	// 3. A URN that is NOT part of the snapshot is a hard NotFound — the
	// registry does NOT silently fall back to defver 0 (the flat path that
	// 404s). This is the fail-hard contract that replaced the silent v0
	// fallback.
	_, err = registry.MediaDefverFor("media:enc=utf8;ext=zzz-not-in-snapshot")
	require.Error(t, err, "a URN outside the manifest must NOT resolve to a defver")
	assert.Contains(t, err.Error(), "not part of manifest",
		"the error must name the missing-from-manifest cause, not a misleading 404")
}

// TEST136 (deleted): exercised the private `cacheKey` method on
// the unified FabricRegistry. The on-disk cache filename scheme is
// an implementation detail of the persistence layer; equivalent
// observable behavior — that two equivalent URNs land in the same
// cache slot — is covered by Test140 (`same_cap_different_spellings_same_url`).
// Rust and Python dropped this; this deletion keeps the Go mirror
// in parity.

// TEST136 (deleted): exercised the private `cacheKey` method on
// the unified FabricRegistry. The on-disk cache filename scheme is
// an implementation detail of the persistence layer; equivalent
// observable behavior — that two equivalent URNs land in the same
// cache slot — is covered by Test140 (`same_cap_different_spellings_same_url`).
// Rust and Python dropped this; this deletion keeps the Go mirror
// in parity.
func Test6186_RegistryGetCap(t *testing.T) {
	registry := NewForTest()

	// A URN absent from the pinned manifest is a hard not-found, and the
	// message names the manifest — not the network — because the lookup never
	// gets that far.
	_, err := registry.GetCap(regTestUrn("test;target=fake"))
	require.Error(t, err)
	assert.True(t, IsNotFound(err), "expected a not-found, got %v", err)
	assert.Contains(t, err.Error(), "is not part of manifest v1")
}

// TEST6325: Registry validation

// TEST6325: Registry validation

// TEST6325: Registry validation
func Test6325_RegistryValidation(t *testing.T) {
	registry := NewForTest()

	capUrn, err := urn.NewCapUrnFromString(regTestUrn("test;target=fake"))
	require.NoError(t, err)
	local := cap.NewCap(capUrn, "Test Command", []string{"test-cmd"})

	// Validation resolves the canonical definition first, so a cap the fabric
	// does not carry fails there rather than reporting a false match.
	err = registry.ValidateCap(local)
	assert.Error(t, err)
}

// TEST6329: Cache operations

// TEST6329: Cache operations

// TEST6329: Cache operations
func Test6329_CacheOperations(t *testing.T) {
	registry := NewForTest()
	if err := registry.AddSpec(media.StoredMediaDef{
		Urn: "media:enc=utf8;fmt=json;record", MediaType: "application/json", Title: "JSON"}); err != nil {
		panic(err)
	}
	_, err := registry.GetCachedMediaDef("media:enc=utf8;fmt=json;record")
	require.NoError(t, err)

	require.NoError(t, registry.ClearCache())

	// Clearing drops what was cached and leaves the cache root usable — and the
	// mandatory identity cap survives, because it is not cached content.
	_, err = registry.GetCachedMediaDef("media:enc=utf8;fmt=json;record")
	assert.Error(t, err, "a cleared media def is not at hand")
	assert.DirExists(t, registry.CacheDir())
	_, err = registry.GetCachedCap("cap:effect=none")
	assert.NoError(t, err, "identity must survive a cache clear")
}

// TEST6382: Test parsing registry JSON without stdin args verifies cap structure

// TEST6382: Test parsing registry JSON without stdin args verifies cap structure

// TEST6382: Test parsing registry JSON without stdin args verifies cap structure
func Test6382_parse_registry_json(t *testing.T) {
	// JSON without stdin args - means cap doesn't accept stdin
	jsonData := `{"urn":"cap:in=\"media:listing-id\";use-grinder;out=\"media:id;task\"","aliases": ["grinder_task"],"title":"Create Grinder Tool Task","args":[{"media_urn":"media:listing-id","name":"opt1","required":true,"sources":[{"cli_flag":"--listing-id"}]}]}`

	var registryResp cap.RegistryCapResponse
	err := json.Unmarshal([]byte(jsonData), &registryResp)
	require.NoError(t, err, "Failed to parse JSON")

	cap, err := registryResp.ToCap()
	require.NoError(t, err)
	assert.Equal(t, "Create Grinder Tool Task", cap.Title)
	assert.Equal(t, "grinder_task", cap.PrimaryAlias())
	assert.Nil(t, cap.GetStdinMediaUrn(), "No stdin source in args means no stdin support")
}

// TEST138: Test parsing registry JSON with stdin args verifies stdin media URN extraction

// TEST6388: Per-cap URL is /caps/<sha256-hex> — no URN-grammar characters in the path, no percent-encoding gymnastics.

// TEST6388: Per-cap URL is /caps/<sha256-hex> — no URN-grammar characters in the path, no percent-encoding gymnastics.

// TEST6388: Per-cap URL is /caps/<sha256-hex> — no URN-grammar characters in the path, no percent-encoding gymnastics.
func Test6388_per_cap_url_uses_sha256(t *testing.T) {
	registryURL := buildRegistryURL(`cap:in="media:string";test;out="media:object"`)

	assert.Contains(t, registryURL, "/caps/", "URL must use the /caps/ path prefix")
	assert.NotContains(t, registryURL, "cap:", "URL must not contain raw cap: URN syntax")
	assert.NotContains(t, registryURL, "%3A", "URL must not contain percent-encoded URN characters")
	assert.NotContains(t, registryURL, "%3D", "URL must not contain percent-encoded URN characters")
	assert.NotContains(t, registryURL, "%3B", "URL must not contain percent-encoded URN characters")
}

// TEST6391: Equivalent URNs (different tag order, etc.) hash to the
// same key. This is the property that makes cross-language lookups
// land at the same registry object regardless of which capdag
// implementation issued the request.

// TEST6391: Equivalent URNs (different tag order, etc.) hash to the
// same key. This is the property that makes cross-language lookups
// land at the same registry object regardless of which capdag
// implementation issued the request.

// TEST6391: Equivalent URNs (different tag order, etc.) hash to the
// same key. This is the property that makes cross-language lookups
// land at the same registry object regardless of which capdag
// implementation issued the request.
func Test6391_same_cap_different_spellings_same_url(t *testing.T) {
	urlA := buildRegistryURL(`cap:in="media:listing-id";use-grinder;out="media:task;id"`)
	urlB := buildRegistryURL(`cap:out="media:task;id";in="media:listing-id";use-grinder`)
	assert.Equal(t, urlA, urlB, "Equivalent URNs must hash to the same registry key")
}

// TEST141: URL has the right shape — protocol, host, /caps/ prefix, 64 hex chars, no extension.

// TEST6396: A malformed cap URN must FAIL HARD, not be passed through raw (the
// old silent fallback) and surface later as a misleading "not in manifest" /
// cache-miss. The `out` value below contains an unquoted `=`, which the cap
// grammar rejects. Against the old `if err == nil { normalized = ... }`
// fallback, normalizeCapUrn returned the raw string and GetCap then reported a
// not-found/manifest error; this test asserts the truthful parse error and that
// no path panics on a bad URN.

// TEST6396: A malformed cap URN must FAIL HARD, not be passed through raw (the
// old silent fallback) and surface later as a misleading "not in manifest" /
// cache-miss. The `out` value below contains an unquoted `=`, which the cap
// grammar rejects. Against the old `if err == nil { normalized = ... }`
// fallback, normalizeCapUrn returned the raw string and GetCap then reported a
// not-found/manifest error; this test asserts the truthful parse error and that
// no path panics on a bad URN.

// TEST6396: A malformed cap URN must FAIL HARD, not be passed through raw (the
// old silent fallback) and surface later as a misleading "not in manifest" /
// cache-miss. The `out` value below contains an unquoted `=`, which the cap
// grammar rejects. Against the old `if err == nil { normalized = ... }`
// fallback, normalizeCapUrn returned the raw string and GetCap then reported a
// not-found/manifest error; this test asserts the truthful parse error and that
// no path panics on a bad URN.
func Test6396_MalformedCapUrnFailsHard(t *testing.T) {
	malformed := `cap:coerce;in="media:integer;numeric";out=media:enc=utf8`

	// Direct normalization helper must return an error, NOT the raw string.
	normalized, err := NormalizeCapURN(malformed)
	require.Error(t, err, "normalizeCapUrn on a malformed URN must error, not fall back to the raw string")
	assert.Empty(t, normalized, "no normalized value on parse failure")
	assert.Contains(t, err.Error(), "malformed cap URN",
		"the error must name the malformation, not masquerade as not-found")

	// Public path (GetCap) must surface the parse error, NOT a not-found /
	// manifest error. It must not panic.
	registry := NewForTest()
	cap, gerr := registry.GetCap(malformed)
	require.Error(t, gerr, "malformed cap URN must not resolve")
	assert.Nil(t, cap, "no cap returned for a malformed URN")
	assert.Contains(t, gerr.Error(), "malformed cap URN",
		"GetCap on a malformed URN must be a parse/malformed error, not a not-found error")
	assert.NotContains(t, gerr.Error(), "not found",
		"the malformed-URN error must not be reported as a not-found")
	assert.NotContains(t, gerr.Error(), "manifest",
		"the malformed-URN error must not be reported as a manifest miss")

	// The synchronous lookup reports a malformed URN as malformed, no panic.
	got, cerr := registry.GetCachedCap(malformed)
	assert.Equal(t, ErrParse, kindOf(cerr), "GetCachedCap on a malformed URN must be a parse error")
	assert.Nil(t, got, "GetCachedCap on a malformed URN must return nil")
}

// TEST1894: selectDisplayAlias picks the SHORTEST name, ties broken
// alphabetically. This is the deterministic ordering every aliased-display
// surface relies on; a regression here silently changes which alias the whole
// UI renders. Mirrors Rust registry::test1894.

// TEST908: cached caps remain accessible while offline.

// Per-cap URL construction. The new scheme uses /caps/<sha256>,
// where the hash is computed over the canonical URN's UTF-8 bytes.
// buildRegistryURL replicates the construction logic from fetchFromRegistry.
// buildCap is the same fixture `machine` uses, duplicated here because a test
// helper is not exported and these tests moved packages. Keeping it identical
// keeps the fixtures the moved tests were written against unchanged.

// Per-cap URL construction. The new scheme uses /caps/<sha256>,
// where the hash is computed over the canonical URN's UTF-8 bytes.
// buildRegistryURL replicates the construction logic from fetchFromRegistry.
// buildCap is the same fixture `machine` uses, duplicated here because a test
// helper is not exported and these tests moved packages. Keeping it identical
// keeps the fixtures the moved tests were written against unchanged.
func buildCap(capUrnStr, title string, argMediaUrns []string, outputMediaUrn string) *cap.Cap {
	capUrnParsed, err := urn.NewCapUrnFromString(capUrnStr)
	if err != nil {
		panic("test fixture: invalid cap URN " + capUrnStr + ": " + err.Error())
	}
	args := make([]cap.CapArg, len(argMediaUrns))
	for i, mu := range argMediaUrns {
		stdinVal := mu
		args[i] = cap.NewCapArg(mu, "input", true, []cap.ArgSource{{Stdin: &stdinVal}})
	}
	output := cap.NewCapOutput(outputMediaUrn, "output", "output of "+title)
	return &cap.Cap{
		Urn:     capUrnParsed,
		Title:   title,
		Aliases: []string{"test-fixture://" + title},
		Args:    args,
		Outputs: []cap.CapOutput{*output},
	}
}

func buildRegistryURL(capUrn string) string {
	normalized, err := NormalizeCapURN(capUrn)
	if err != nil {
		panic(fmt.Sprintf("the test passes a valid cap URN: %v", err))
	}
	url, _ := definitionURLAndCachePath("/tmp/capdag-test-cache-caps", layoutLocations(DefaultFabricAnchor), "caps", normalized, 1)
	return url
}

// layoutLocations is the locations of a fabric published at anchor in the
// publisher's layout.
func layoutLocations(anchor string) Locations {
	locations, err := LocationsFromCharter(PublisherLayoutCharter(anchor))
	if err != nil {
		panic(fmt.Sprintf("the publisher-layout charter is a fabric charter: %v", err))
	}
	return locations
}

// TEST6388: Per-cap URL is /caps/<sha256-hex> — no URN-grammar characters in the path, no percent-encoding gymnastics.

// Test helper for registry tests

// Test helper for registry tests

// Test helper for registry tests
func regTestUrn(tags string) string {
	if tags == "" {
		return `cap:in="media:void";out="media:object"`
	}
	return `cap:in="media:void";out="media:object";` + tags
}

// TEST614: Verify registry creation succeeds and cache directory exists

// TEST1899: a media def published under a manifest (v >= 1) resolves to the
// VERSIONED object path `/media/<sha>/<defver>.json`, never the legacy flat
// path `/media/<sha>`. The flat path is the pre-manifest (v0) layout; a
// registry that silently runs in v0 mode fetches it and 404s every lookup
// against a versioned registry — the exact regression where a fabric-registry
// mirror defaulted its manifest version to 0. This pins both the URL rule and
// the manifest-driven defver resolution. Mirrors the Rust reference's
// test0144_media_def_resolves_to_versioned_object_path_under_manifest.

// fileMediaURNs is the URNs of the file media types FileMediaForExtension
// answers for extension.
func fileMediaURNs(t *testing.T, registry *FabricRegistry, extension string) []string {
	t.Helper()
	defs, err := registry.FileMediaForExtension(extension)
	require.NoError(t, err, ".%s", extension)
	urns := make([]string, 0, len(defs))
	for _, def := range defs {
		urns = append(urns, def.Urn)
	}
	return urns
}

// TEST607: file_media_for_extension answers no file type for an extension no
// definition of the manifest declares
func Test607_file_media_for_an_unknown_extension_is_none(t *testing.T) {
	registry := NewForTest()
	if err := registry.AddSpec(media.StoredMediaDef{
		Urn:        "media:document;ext=pdf",
		MediaType:  "application/pdf",
		Title:      "PDF Document",
		Extensions: []string{"pdf"},
	}); err != nil {
		panic(err)
	}

	assert.Empty(t, fileMediaURNs(t, registry, "zzzzunknown"), "no definition declares .zzzzunknown")
}

// TEST608: file_media_for_extension answers the file media definitions that
// list the extension, whatever its case
func Test608_file_media_for_extension_lists_the_declaring_definitions(t *testing.T) {
	registry := NewForTest()
	if err := registry.AddSpec(media.StoredMediaDef{
		Urn:        "media:document;ext=pdf",
		MediaType:  "application/pdf",
		Title:      "PDF Document",
		Extensions: []string{"pdf"},
	}); err != nil {
		panic(err)
	}

	lower := fileMediaURNs(t, registry, "pdf")
	assert.Equal(t, []string{"media:document;ext=pdf"}, lower)
	assert.Equal(t, lower, fileMediaURNs(t, registry, "PDF"))
}

// TEST609: a definition that lists an extension but carries no `ext=`
// file-type tag is content, not a file type: it is never a file type of the
// extension, even when it is cached
func Test609_content_types_that_list_an_extension_are_no_file_types(t *testing.T) {
	registry := NewForTest()
	if err := registry.AddSpec(media.StoredMediaDef{
		Urn:        "media:download-result;enc=utf8;fmt=json;record",
		MediaType:  "application/json",
		Title:      "Model Download Result",
		Extensions: []string{"json"},
	}); err != nil {
		panic(err)
	}
	if err := registry.AddSpec(media.StoredMediaDef{
		Urn:        "media:enc=utf8;ext=json;fmt=json",
		MediaType:  "application/json",
		Title:      "JSON File",
		Extensions: []string{"json"},
	}); err != nil {
		panic(err)
	}

	assert.Equal(t, []string{"media:enc=utf8;ext=json;fmt=json"}, fileMediaURNs(t, registry, "json"))
}

// TEST610: get_cached_media_def answers NotFound for a media def the manifest
// does not name, and the def for a known one
func Test610_get_cached_spec(t *testing.T) {
	registry := NewForTest()

	// Unknown spec
	_, err := registry.GetCachedMediaDef("media:nonexistent;xyzzy")
	assert.True(t, IsNotFound(err), "an unknown media def is not found: %v", err)

	// Add a spec and verify retrieval
	if err := registry.AddSpec(media.StoredMediaDef{
		Urn:       "media:enc=utf8;test;spec",
		MediaType: "text/plain",
		Title:     "Test Spec",
	}); err != nil {
		panic(err)
	}

	retrieved, err := registry.GetCachedMediaDef("media:enc=utf8;test;spec")
	require.NoError(t, err, "Should find spec by URN")
	assert.Equal(t, "Test Spec", retrieved.Title)
}

// TEST618 lives in profile_test.go (profile schema registry creation with a
// temp disk cache) — it is the genuine Rust TEST618 (media/profile.rs). The
// former spec_test.go TEST618 was a tautological NotNil-only duplicate over the
// in-memory FabricRegistry and was removed.

// TEST615 (deleted): exercised the on-disk cache-key hashing
// scheme — an internal persistence detail with no user-observable
// behavior. Rust and Python dropped this for the same reason; this
// deletion keeps the Go mirror in parity.

// TEST616: StoredMediaDef converts to MediaDef preserving every field.

// TEST617: Verify normalize_media_urn produces consistent non-empty results
func Test617_normalize_media_urn(t *testing.T) {
	urn1, err1 := NormalizeMediaURN("media:string")
	urn2, err2 := NormalizeMediaURN("media:string")
	assert.NoError(t, err1)
	assert.NoError(t, err2)
	assert.NotEmpty(t, urn1)
	assert.NotEmpty(t, urn2)
	assert.Equal(t, urn1, urn2)
}

// TEST12714: a definition a registry serves is held to the definition rules
// before it is cached or returned. One that does not parse is a parse error;
// one that parses and breaks a rule is a validation error naming the cap and
// the rule.
func Test12714_a_served_definition_is_held_to_the_definition_rules(t *testing.T) {
	const capURN = `cap:in="media:document;ext=pdf";disbind;out="media:enc=utf8;page"`
	definition := func(args []any, outputs []any) []byte {
		body, err := json.Marshal(map[string]any{
			"urn": capURN, "version": 1, "aliases": []string{"disbind"}, "title": "Disbind PDF",
			"args": args, "outputs": outputs,
		})
		require.NoError(t, err)
		return body
	}
	main := func(stdin string) map[string]any {
		return map[string]any{
			"media_urn": "media:enc=utf8;file-path", "name": "document", "required": true,
			"sources": []any{map[string]any{"stdin": stdin}},
		}
	}
	page := map[string]any{"media_urn": "media:enc=utf8;page", "name": "pages", "output_description": "Pages"}
	key, err := NormalizeCapURN(capURN)
	require.NoError(t, err)

	c, err := checkedCapDefinition(definition([]any{main("media:document;ext=pdf")}, []any{page}), key, 1)
	require.NoError(t, err, "a valid definition")
	require.NotNil(t, c.MainOutput())
	assert.Equal(t, "pages", c.MainOutput().Name)

	_, err = checkedCapDefinition([]byte("{not json"), key, 1)
	require.Error(t, err)
	assert.Equal(t, ErrParse, kindOf(err))

	// The cap URN says it produces pages, and the definition declares no such output.
	_, err = checkedCapDefinition(definition([]any{main("media:document;ext=pdf")}, []any{}), key, 1)
	require.Error(t, err)
	assert.Equal(t, ErrValidation, kindOf(err))
	assert.Contains(t, err.Error(), "RULE21")
	assert.Contains(t, err.Error(), "disbind")

	// The main input is declared under a type that is not the cap's `in=`.
	_, err = checkedCapDefinition(definition([]any{main("media:document")}, []any{page}), key, 1)
	require.Error(t, err)
	assert.Equal(t, ErrValidation, kindOf(err))
	assert.Contains(t, err.Error(), "RULE15")
}

// TEST12715: the cache holds only checked definitions, so one on disk that
// breaks a rule was written under other rules: loading drops its file and
// keeps the rest, and the definition is fetched anew when next asked for.
func Test12715_a_cached_definition_that_breaks_a_rule_is_dropped(t *testing.T) {
	cacheDir := t.TempDir()
	capOf := func(op string) *cap.Cap {
		u, err := urn.NewCapUrnFromString(`cap:in="media:void";` + op + `;out="media:record"`)
		require.NoError(t, err)
		c := cap.NewCap(u, op, []string{op})
		c.Version = 3
		return c
	}
	kept := capOf("kept")
	kept.AddOutput(*cap.NewCapOutput("media:record", "record", "The record"))
	// The same shape without the output its URN states (RULE21).
	stale := capOf("stale")

	manifest := media.EmptyManifest(11)
	files := make([]string, 0, 2)
	for _, c := range []*cap.Cap{kept, stale} {
		key, err := NormalizeCapURN(c.Urn.String())
		require.NoError(t, err)
		manifest.Caps[key] = 3
		file := entryPath(cacheDir, "caps", key, 3)
		storeTestCap(t, file, c)
		files = append(files, file)
	}

	pinned, err := loadPinnedEntries(cacheDir, manifest)
	require.NoError(t, err)
	require.Len(t, pinned.caps, 1, "only the valid definition is loaded: %v", sortedKeys(pinned.caps))
	for _, c := range pinned.caps {
		assert.Equal(t, "kept", c.Title)
	}
	_, err = os.Stat(files[0])
	assert.NoError(t, err)
	_, err = os.Stat(files[1])
	assert.True(t, os.IsNotExist(err), "the stale entry's file is removed")
}

// storeTestCap writes c as the cap cache entry at file, as the registry
// writes one.
func storeTestCap(t *testing.T, file string, c *cap.Cap) {
	t.Helper()
	definition, err := json.Marshal(c)
	require.NoError(t, err)
	require.NoError(t, storeEntry(file, capCacheEntry{Definition: definition}, "cap"))
}

// TEST12816: fetching a cap requires the definition of every media URN a
// machine can meet through it: its in= and out=, every arg's own URN and
// the type it accepts, and every output's URN — not the main output's
// alone. Each once, the universal type `media:` among them (it is a
// definition like any other); a URN that does not parse fails the footprint
// rather than being left out of it.
func Test12816_a_caps_media_footprint_covers_every_output_and_accepted_type(t *testing.T) {
	u, err := urn.NewCapUrnFromString(`cap:in="media:document;ext=pdf";footprint;out="media:enc=utf8"`)
	require.NoError(t, err)
	c := cap.NewCap(u, "Footprint", []string{"footprint"})
	stdin := "media:document;ext=pdf"
	second, anything := "--second", "--anything"
	c.Args = append(c.Args,
		cap.NewCapArg("media:enc=utf8;file-path", "document", true, []cap.ArgSource{{Stdin: &stdin}}),
		cap.NewCapArg("media:enc=utf8;second", "second", false, []cap.ArgSource{{CliFlag: &second}}).
			Accepting("media:enc=utf8;accepted"),
		cap.NewCapArg("media:", "anything", false, []cap.ArgSource{{CliFlag: &anything}}),
	)
	c.AddOutput(*cap.NewCapOutput("media:enc=utf8", "text", "text"))
	c.AddOutput(*cap.NewCapOutput("media:enc=utf8;rest", "rest", "rest"))

	var expected []string
	for _, each := range []string{
		"media:document;ext=pdf",
		"media:enc=utf8",
		"media:enc=utf8;file-path",
		"media:enc=utf8;second",
		"media:enc=utf8;accepted",
		"media:enc=utf8;rest",
		"media:",
	} {
		normalized, err := NormalizeMediaURN(each)
		require.NoError(t, err)
		expected = append(expected, normalized)
	}
	got, err := collectReferencedMediaURNs(c)
	require.NoError(t, err)
	assert.ElementsMatch(t, expected, shapesOf(got), "each once, the universal type included")

	c.AddOutput(*cap.NewCapOutput("not a urn", "broken", "broken"))
	_, err = collectReferencedMediaURNs(c)
	require.Error(t, err, "a URN that does not parse fails the footprint")
	assert.Equal(t, ErrParse, kindOf(err))
}

// TEST1974: the universal type `media:` is a definition like any other: under
// a versioned manifest it resolves at the definition version the manifest
// pins, and a manifest that does not hold it does not resolve it.
func Test1974_the_universal_type_resolves_at_its_pinned_defver(t *testing.T) {
	reg := NewForTest()
	reg.manifestVersion = 12
	reg.manifest = media.EmptyManifest(12)
	reg.manifest.Media["media:"] = 2
	defver, err := reg.MediaDefverFor("media:")
	require.NoError(t, err)
	assert.Equal(t, uint32(2), defver)

	delete(reg.manifest.Media, "media:")
	_, err = reg.MediaDefverFor("media:")
	require.Error(t, err)
	assert.Equal(t, ErrNotFound, kindOf(err), "%v", err)
	assert.Contains(t, err.Error(), "media def 'media:' is not part of manifest v12")
}

// =============================================================================
// Dims
// =============================================================================

func testDim(name string, version uint32, values ...string) media.StoredDim {
	dim := media.StoredDim{
		Name:          name,
		Version:       version,
		Title:         "Title of " + name,
		Documentation: "## " + name + "\nWhat " + name + " is.",
		Values:        []media.StoredDimValue{},
	}
	for _, v := range values {
		doc := "The " + v + " value."
		dim.Values = append(dim.Values, media.StoredDimValue{
			Name:          v,
			Title:         strings.ToUpper(v),
			Tags:          []media.DimTag{{Key: name, Value: v}},
			Documentation: &doc,
		})
	}
	return dim
}

// TEST1966: the Manifest type round-trips a `dims` map (name -> defver)
// through JSON, and a manifest without one is refused: every manifest this
// library reads names the dims of its snapshot.
func Test1966_ManifestCarriesADimsMapAndRequiresIt(t *testing.T) {
	body := `{"version":11,"previous":10,"caps":{},"media":{},"aliases":{},"dims":{"language":1,"file-type":2}}`
	var m media.Manifest
	require.NoError(t, json.Unmarshal([]byte(body), &m))
	assert.Equal(t, uint32(1), m.Dims["language"])
	assert.Equal(t, uint32(2), m.Dims["file-type"])
	out, err := json.Marshal(&m)
	require.NoError(t, err)
	var back map[string]any
	require.NoError(t, json.Unmarshal(out, &back))
	assert.Equal(t, float64(2), back["dims"].(map[string]any)["file-type"])

	without := `{"version":11,"previous":10,"caps":{},"media":{},"aliases":{}}`
	var refused media.Manifest
	err = json.Unmarshal([]byte(without), &refused)
	require.Error(t, err, "a manifest without dims is refused")
	assert.Contains(t, err.Error(), "dims")
}

// TEST1967: GetDim returns a dim the registry holds; a name the pinned
// manifest does not list is NotFound naming the manifest version, decided
// before any fetch (the registry is offline, and the error is not the offline
// one); a string that is no dim name is refused as such.
func Test1967_GetDimResolvesThroughTheManifest(t *testing.T) {
	reg := NewForTest()
	if err := reg.InsertCachedDimForTest(testDim("language", 1, "en", "es")); err != nil {
		panic(err)
	}
	got, err := reg.GetDim("language")
	require.NoError(t, err, "a held dim resolves")
	require.NotNil(t, got.Value("es"))
	assert.Equal(t, "ES", got.Value("es").Title)
	defver, err := reg.DimDefverFor("language")
	require.NoError(t, err)
	assert.Equal(t, uint32(1), defver)

	reg.SetOffline(true)
	_, err = reg.GetDim("tone")
	require.Error(t, err, "an unlisted dim is not found")
	assert.Equal(t, ErrNotFound, kindOf(err), "%v", err)
	assert.Contains(t, err.Error(), "dim 'tone' is not part of manifest v1")

	_, err = reg.GetDim("Tone")
	require.Error(t, err)
	assert.Equal(t, ErrValidation, kindOf(err), "%v", err)
}

// TEST1968: a dim is addressed at dims/<sha256-of-name>/<defver>.json, on the
// registry and in the cache; a body served for it must be that dim at that
// version, with no field this library does not know, and must hold (values
// present, names unique).
func Test1968_ADimObjectIsTheDimAndVersionAskedFor(t *testing.T) {
	cache := filepath.Join(os.TempDir(), "capdag-test-cache-1968")
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte("language")))
	url, path := definitionURLAndCachePath(cache, layoutLocations("https://fabric.example.test"), "dims", "language", 3)
	assert.Equal(t, "https://fabric.example.test/dims/"+hash+"/3.json", url)
	assert.Equal(t, filepath.Join(cache, "dims", hash, "3.json"), path)

	good, err := json.Marshal(testDim("language", 3, "en"))
	require.NoError(t, err)
	dim, err := checkedDim(good, "language", 3)
	require.NoError(t, err)
	assert.Equal(t, "language", dim.Name)

	_, err = checkedDim(good, "file-type", 3)
	require.Error(t, err)
	assert.Equal(t, ErrParse, kindOf(err))
	assert.Contains(t, err.Error(), "does not match requested name")

	_, err = checkedDim(good, "language", 2)
	require.Error(t, err)
	assert.Equal(t, ErrParse, kindOf(err))
	assert.Contains(t, err.Error(), "manifest pins defver 2")

	var extra map[string]any
	require.NoError(t, json.Unmarshal(good, &extra))
	extra["predicates"] = []any{}
	extraBody, err := json.Marshal(extra)
	require.NoError(t, err)
	_, err = checkedDim(extraBody, "language", 3)
	require.Error(t, err)
	assert.Equal(t, ErrParse, kindOf(err))
	assert.Contains(t, err.Error(), "predicates")

	twice, err := json.Marshal(testDim("language", 3, "en", "en"))
	require.NoError(t, err)
	_, err = checkedDim(twice, "language", 3)
	require.Error(t, err)
	assert.Equal(t, ErrValidation, kindOf(err))
	assert.Contains(t, err.Error(), "declares value 'en' more than once")

	none, err := json.Marshal(testDim("language", 3))
	require.NoError(t, err)
	_, err = checkedDim(none, "language", 3)
	require.Error(t, err)
	assert.Equal(t, ErrValidation, kindOf(err))
}

func dimRefs(pairs ...[2]string) []media.DimRef {
	refs := make([]media.DimRef, 0, len(pairs))
	for _, p := range pairs {
		refs = append(refs, media.NewDimRef(p[0], p[1]))
	}
	return refs
}

func capWithDims(t *testing.T, urnStr string, refs []media.DimRef) *cap.Cap {
	t.Helper()
	parsed, err := urn.NewCapUrnFromString(urnStr)
	require.NoError(t, err)
	c := cap.NewCap(parsed, "t", []string{"t"})
	c.Version = 1
	c.Dims = refs
	return c
}

// TEST1971: what is loaded from the disk cache is kept only as the pinned
// manifest names it — a dim at another version is dropped — and a definition
// is kept only when every dim it names survives with the value it names.
func Test1971_TheDiskCacheKeepsDefinitionsOnlyWithTheirPinnedDims(t *testing.T) {
	manifest := media.EmptyManifest(11)
	manifest.Dims["language"] = 2
	manifest.Dims["medium"] = 1
	capURNs := []string{"cap:a;in=media:;out=media:", "cap:b;in=media:;out=media:", "cap:c;in=media:;out=media:"}
	normalized := make([]string, len(capURNs))
	for i, u := range capURNs {
		n, err := NormalizeCapURN(u)
		require.NoError(t, err)
		normalized[i] = n
		manifest.Caps[n] = 1
	}
	manifest.Media["media:x"] = 1
	manifest.Media["media:y"] = 1

	caps := map[string]*cap.Cap{
		normalized[0]: capWithDims(t, capURNs[0], dimRefs([2]string{"medium", "text"})),
		normalized[1]: capWithDims(t, capURNs[1], dimRefs([2]string{"language", "en"})),
		normalized[2]: capWithDims(t, capURNs[2], nil),
	}
	specs := map[string]media.StoredMediaDef{
		"media:x": {Urn: "media:x", Version: 1, MediaType: "text/plain", Title: "t", Dims: dimRefs([2]string{"medium", "text"})},
		"media:y": {Urn: "media:y", Version: 1, MediaType: "text/plain", Title: "t", Dims: dimRefs([2]string{"medium", "audio"})},
	}
	aliases := map[string]media.StoredAlias{}
	dims := map[string]media.StoredDim{
		"language": testDim("language", 1, "en"), // the manifest pins 2
		"medium":   testDim("medium", 1, "text"),
	}

	retainPinned(manifest, caps, specs, aliases, dims)
	assert.Equal(t, []string{"medium"}, sortedKeys(dims), "a dim at another version is dropped")
	assert.Equal(t, sortedStrings([]string{normalized[0], normalized[2]}), sortedKeys(caps),
		"the cap naming the dropped dim is dropped with it")
	assert.Equal(t, []string{"media:x"}, sortedKeys(specs), "a value the dim lacks drops the definition")
}

// TEST1976: a cap a registry serves is the cap that was asked for, at the
// version the manifest pins: another cap's body, or this cap at another
// version, is refused before it is cached.
func Test1976_AServedCapIsTheOneAskedForAtItsPinnedVersion(t *testing.T) {
	const capURN = `cap:in="media:document;ext=pdf";disbind;out="media:enc=utf8;page"`
	key, err := NormalizeCapURN(capURN)
	require.NoError(t, err)
	body := func(urn string, version uint32) []byte {
		b, err := json.Marshal(map[string]any{
			"urn": urn, "version": version, "aliases": []string{"disbind"}, "title": "Disbind PDF",
			"args": []any{map[string]any{
				"media_urn": "media:document;ext=pdf", "name": "document", "required": true,
				"sources": []any{map[string]any{"stdin": "media:document;ext=pdf"}},
			}},
			"outputs": []any{map[string]any{"media_urn": "media:enc=utf8;page", "name": "pages", "output_description": "Pages"}},
		})
		require.NoError(t, err)
		return b
	}

	c, err := checkedCapDefinition(body(capURN, 3), key, 3)
	require.NoError(t, err, "the matching body")
	assert.Equal(t, uint32(3), c.Version)

	_, err = checkedCapDefinition(body(`cap:in="media:document;ext=pdf";bind;out="media:enc=utf8;page"`, 3), key, 3)
	require.Error(t, err)
	assert.Equal(t, ErrParse, kindOf(err))
	assert.Contains(t, err.Error(), "does not match requested URN")

	_, err = checkedCapDefinition(body(capURN, 2), key, 3)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "reports version 2 but manifest pins defver 3")
}

// TEST1977: a media definition a registry serves is the one that was asked
// for, at the version the manifest pins.
func Test1977_AServedMediaDefIsTheOneAskedForAtItsPinnedVersion(t *testing.T) {
	key, err := NormalizeMediaURN("media:document;ext=pdf")
	require.NoError(t, err)
	body := func(urn string, version uint32) []byte {
		b, err := json.Marshal(map[string]any{"urn": urn, "version": version, "media_type": "application/pdf", "title": "PDF"})
		require.NoError(t, err)
		return b
	}

	spec, err := checkedMediaDef(body("media:ext=pdf;document", 3), key, 3)
	require.NoError(t, err, "the matching body, its tags in another order")
	assert.Equal(t, uint32(3), spec.Version)

	_, err = checkedMediaDef(body("media:ext=png;image", 3), key, 3)
	require.Error(t, err)
	assert.Equal(t, ErrParse, kindOf(err))
	assert.Contains(t, err.Error(), "does not match requested URN")

	_, err = checkedMediaDef(body("media:document;ext=pdf", 2), key, 3)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "reports version 2 but manifest pins defver 3")
}

// TEST1978: every definition a manifest pins is at version 1 or later; a
// manifest pinning one at 0 is refused, and no registry is pinned at
// manifest 0.
func Test1978_AManifestPinningADefinitionAtZeroIsRefused(t *testing.T) {
	manifest := media.EmptyManifest(14)
	manifest.Caps["cap:effect=none"] = 13
	require.NoError(t, checkManifestDefvers(manifest))

	manifest.Media["media:"] = 0
	err := checkManifestDefvers(manifest)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "manifest v14 pins 'media:' at 0, which is no definition version")

	assert.Panics(t, func() { NewForTestWithConfigAndVersion(DefaultConfig(), 0) },
		"a registry is pinned at manifest 1 or later")
}

// TEST1979: the identity cap is held at the version the pinned manifest holds
// it at, and the manifest is not rewritten; a manifest without the identity
// cap is refused, naming it.
func Test1979_TheIdentityCapIsHeldAtTheVersionItsManifestPins(t *testing.T) {
	r := NewForTestWithConfigAndVersion(DefaultConfig(), 14)
	identity, err := cap.IdentityCap()
	require.NoError(t, err)
	key, err := NormalizeCapURN(identity.Urn.String())
	require.NoError(t, err)
	r.manifest.Caps[key] = 13
	delete(r.cachedCaps, key)

	require.NoError(t, r.EnsureIdentityCap())
	assert.Equal(t, uint32(13), r.cachedCaps[key].Version)
	assert.Equal(t, uint32(13), r.manifest.Caps[key], "the manifest still pins 13")

	delete(r.manifest.Caps, key)
	delete(r.cachedCaps, key)
	err = r.EnsureIdentityCap()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "does not hold the identity cap 'cap:effect=none'")
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return sortedStrings(keys)
}

func sortedStrings(s []string) []string {
	out := append([]string(nil), s...)
	sort.Strings(out)
	return out
}

// TEST1972: a definition is cached only once every dim it names is held, with
// the value it names. A dim the manifest does not list is refused naming the
// definition, the dim and the manifest version, before any fetch; a value the
// dim does not declare is refused naming all three; one dim named twice is
// refused.
func Test1972_ADefinitionNeedsEveryDimItNames(t *testing.T) {
	reg := NewForTest()
	if err := reg.InsertCachedDimForTest(testDim("language", 1, "en")); err != nil {
		panic(err)
	}
	reg.SetOffline(true)

	require.NoError(t, reg.ensureDimsCached("cap 'cap:probe'", dimRefs([2]string{"language", "en"})),
		"a held dim and value pass")

	err := reg.ensureDimsCached("cap 'cap:probe'", dimRefs([2]string{"language", "fr"}))
	require.Error(t, err)
	assert.Equal(t, ErrValidation, kindOf(err), "%v", err)
	assert.Equal(t, "cap 'cap:probe' names value 'fr' of dim 'language', which the dim does not declare", err.Error())

	err = reg.ensureDimsCached("cap 'cap:probe'", dimRefs([2]string{"tone", "formal"}))
	require.Error(t, err)
	assert.Equal(t, ErrNotFound, kindOf(err), "%v", err)
	assert.Equal(t, "cap 'cap:probe' names dim 'tone', which is not in manifest v1", err.Error())

	err = reg.ensureDimsCached("cap 'cap:probe'", dimRefs([2]string{"language", "en"}, [2]string{"language", "en"}))
	require.Error(t, err)
	assert.Equal(t, ErrValidation, kindOf(err), "%v", err)
	assert.Contains(t, err.Error(), "named more than once")
}

// ---------------------------------------------------------------------------
// The disk cache shared by processes that run at once, and by capdag releases
// pinned at different fabric manifests.
// ---------------------------------------------------------------------------

const sharedEntryURN = `cap:in="media:void";shared-entry;out="media:record"`

// sharedEntryVariant is the cap sharedEntryURN at defver 3, titled title, with
// a documentation large enough that writing it is not one step for the file
// system.
func sharedEntryVariant(t *testing.T, title string) *cap.Cap {
	t.Helper()
	u, err := urn.NewCapUrnFromString(sharedEntryURN)
	require.NoError(t, err)
	c := cap.NewCap(u, title, []string{"shared-entry"})
	c.Version = 3
	c.AddOutput(*cap.NewCapOutput("media:record", "record", "The record"))
	c.SetDocumentation(strings.Repeat(title+"\n", 2_000))
	return c
}

// sharedEntryManifest is manifest version pinning sharedEntryURN at defver 3.
func sharedEntryManifest(t *testing.T, version uint32) *media.Manifest {
	t.Helper()
	key, err := NormalizeCapURN(sharedEntryURN)
	require.NoError(t, err)
	manifest := media.EmptyManifest(version)
	manifest.Caps[key] = 3
	return manifest
}

// sharedEntryFile is the file sharedEntryURN at defver 3 is kept in, in the
// manifest version folder cacheDir.
func sharedEntryFile(t *testing.T, cacheDir string) string {
	t.Helper()
	key, err := NormalizeCapURN(sharedEntryURN)
	require.NoError(t, err)
	return entryPath(cacheDir, "caps", key, 3)
}

// TEST1990: many readers and writers on one cache entry at once: every read
// finds one whole entry a writer wrote, never part of one, never none and
// never an error, and no temporary file is left behind. The entry is there
// before the readers start, and they read for as long as any writer writes, so
// every replacement overlaps reads.
func Test1990_concurrent_readers_and_writers_never_see_a_torn_entry(t *testing.T) {
	cacheDir := versionDir(t.TempDir(), 11)
	manifest := sharedEntryManifest(t, 11)
	file := sharedEntryFile(t, cacheDir)
	variants := make([]*cap.Cap, 4)
	entries := make([]capCacheEntry, 4)
	for n := range variants {
		variants[n] = sharedEntryVariant(t, fmt.Sprintf("written by writer %d", n))
		definition, err := json.Marshal(variants[n])
		require.NoError(t, err)
		entries[n] = capCacheEntry{Definition: definition}
	}
	writtenByAWriter := func(c *cap.Cap) bool {
		for _, v := range variants {
			if v.Title == c.Title && c.Documentation != nil && *v.Documentation == *c.Documentation {
				return true
			}
		}
		return false
	}

	var (
		mu       sync.Mutex
		failures []string
		writers  sync.WaitGroup
		readers  sync.WaitGroup
		done     atomic.Bool
		reads    atomic.Int64
	)
	fail := func(message string) {
		mu.Lock()
		defer mu.Unlock()
		failures = append(failures, message)
	}
	require.NoError(t, storeEntry(file, entries[0], "cap"))
	for _, entry := range entries {
		writers.Add(1)
		go func(entry capCacheEntry) {
			defer writers.Done()
			for i := 0; i < 1000; i++ {
				if err := storeEntry(file, entry, "cap"); err != nil {
					fail("a write failed: " + err.Error())
				}
			}
		}(entry)
	}
	// The readers read for as long as any writer writes, so every write
	// overlaps reads.
	for reader := 0; reader < 4; reader++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for !done.Load() {
				reads.Add(1)
				pinned, err := loadPinnedEntries(cacheDir, manifest)
				if err != nil {
					fail(err.Error())
					continue
				}
				if len(pinned.caps) == 0 {
					fail("found no entry while it was being replaced")
				}
				for _, c := range pinned.caps {
					if !writtenByAWriter(c) {
						fail("read a cap no writer wrote: " + c.Title)
					}
				}
			}
		}()
	}
	writers.Wait()
	done.Store(true)
	readers.Wait()

	assert.Positive(t, reads.Load(), "the readers read while the writers wrote")
	if len(failures) > 0 {
		t.Fatalf("%d torn or failed reads, first: %s", len(failures), failures[0])
	}
	pinned, err := loadPinnedEntries(cacheDir, manifest)
	require.NoError(t, err)
	assert.Len(t, pinned.caps, 1, "the entry is there at the end")
	left, err := os.ReadDir(filepath.Dir(file))
	require.NoError(t, err)
	names := make([]string, 0, len(left))
	for _, entry := range left {
		names = append(names, entry.Name())
	}
	assert.Equal(t, []string{"3.json"}, names, "no temporary file is left behind")
}

// TEST1991: two fabric manifest versions share one registry folder: each
// keeps its entries in a folder of its own, and reads only what was cached for
// it, even where both manifests pin the same definition at the same defver.
func Test1991_two_manifest_versions_read_only_their_own_entries(t *testing.T) {
	registryDir := t.TempDir()
	v10 := versionDir(registryDir, 10)
	v13 := versionDir(registryDir, 13)
	assert.NotEqual(t, v10, v13, "each manifest version has a folder of its own")

	storeTestCap(t, sharedEntryFile(t, v10), sharedEntryVariant(t, "cached for manifest 10"))
	pinned, err := loadPinnedEntries(v13, sharedEntryManifest(t, 13))
	require.NoError(t, err)
	assert.Empty(t, pinned.caps, "manifest 13 does not read what was cached for manifest 10")

	storeTestCap(t, sharedEntryFile(t, v13), sharedEntryVariant(t, "cached for manifest 13"))
	title := func(dir string, version uint32) string {
		pinned, err := loadPinnedEntries(dir, sharedEntryManifest(t, version))
		require.NoError(t, err)
		require.Len(t, pinned.caps, 1)
		for _, c := range pinned.caps {
			return c.Title
		}
		return ""
	}
	assert.Equal(t, "cached for manifest 10", title(v10, 10))
	assert.Equal(t, "cached for manifest 13", title(v13, 13))

	a := newForTestInDirAt(DefaultConfig(), registryDir, 10)
	b := newForTestInDirAt(DefaultConfig(), registryDir, 13)
	assert.NotEqual(t, a.CacheDir(), b.CacheDir(), "registries at two manifests cache in two folders")
	assert.Equal(t, registryDir, filepath.Dir(a.CacheDir()), "under one registry folder")
	assert.Equal(t, registryDir, filepath.Dir(b.CacheDir()), "under one registry folder")
}

// TEST1992: an entry that is there and is not what its path names is reported
// naming its file, and left where it is; it is never taken for a missing
// entry. That covers a body that does not parse, one holding another
// definition or defver, and a cached manifest that does not parse.
func Test1992_a_corrupt_entry_is_reported_naming_its_file(t *testing.T) {
	cacheDir := versionDir(t.TempDir(), 11)
	manifest := sharedEntryManifest(t, 11)
	file := sharedEntryFile(t, cacheDir)
	require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o755))

	require.NoError(t, os.WriteFile(file, []byte(`{"definition": {"urn": "cap:in=`), 0o644))
	_, err := loadPinnedEntries(cacheDir, manifest)
	require.Error(t, err, "a truncated entry is an error")
	assert.Equal(t, ErrCache, kindOf(err), "%v", err)
	assert.Contains(t, err.Error(), "the cached cap "+file+" is corrupt: ", "names the file")
	assert.Contains(t, err.Error(), "; remove the file, or run `capdag cache clear`")
	assert.FileExists(t, file, "the file is left for whoever reads the error")

	other := sharedEntryVariant(t, "another defver")
	other.Version = 4
	storeTestCap(t, file, other)
	_, err = loadPinnedEntries(cacheDir, manifest)
	require.Error(t, err, "another defver is an error")
	assert.Equal(t, ErrCache, kindOf(err), "%v", err)
	assert.Contains(t, err.Error(), file)
	assert.Contains(t, err.Error(), "defver 4")
	assert.FileExists(t, file)

	manifestPath := filepath.Join(cacheDir, manifestFile)
	require.NoError(t, os.WriteFile(manifestPath, []byte(`{"version": 11, "prev`), 0o644))
	_, err = loadOrFetchManifest(cacheDir, &http.Client{}, layoutLocations("http://127.0.0.1:9"), 11)
	require.Error(t, err, "a corrupt manifest is an error, not a fetch")
	assert.Equal(t, ErrCache, kindOf(err), "%v", err)
	assert.Contains(t, err.Error(), "the cached manifest "+manifestPath+" is corrupt: ")
	assert.FileExists(t, manifestPath)
}

// TEST7442: opening a cache reads only the entries it holds. A manifest pins
// far more definitions than a cache holds (fabric manifest 21 pins some 33,000
// media, a machine caches a few hundred), and each pin must not cost an attempt
// to open a file that is not there. What is held is checked as before: an entry
// that is not what its path names is refused, naming its file.
func Test7442_opening_a_cache_reads_only_the_entries_it_holds(t *testing.T) {
	cacheDir := versionDir(t.TempDir(), 21)
	manifest := media.EmptyManifest(21)
	for n := 0; n < 10_000; n++ {
		key, err := NormalizeMediaURN(fmt.Sprintf("media:pinned;n=%d", n))
		require.NoError(t, err)
		manifest.Media[key] = 1
	}
	var held []string
	for _, urn := range []string{"media:pinned;n=7", "media:pinned;n=9001"} {
		key, err := NormalizeMediaURN(urn)
		require.NoError(t, err)
		held = append(held, key)
		spec := media.StoredMediaDef{Urn: key, Version: 1, Title: key}
		require.NoError(t, storeEntry(entryPath(cacheDir, "media", key, 1), mediaCacheEntry{Spec: spec}, "media def"))
	}

	before := entriesOpened.Load()
	loaded, err := loadPinnedEntries(cacheDir, manifest)
	require.NoError(t, err, "the cache opens")
	assert.Equal(t, int64(len(held)), entriesOpened.Load()-before, "only the held entries are opened")
	assert.Len(t, loaded.media, len(held), "every held entry is loaded")
	for _, key := range held {
		assert.Contains(t, loaded.media, key)
	}

	file := entryPath(cacheDir, "media", held[0], 1)
	other := media.StoredMediaDef{Urn: held[0], Version: 2}
	require.NoError(t, storeEntry(file, mediaCacheEntry{Spec: other}, "media def"))
	_, err = loadPinnedEntries(cacheDir, manifest)
	require.Error(t, err, "a held entry at another defver is an error")
	assert.Contains(t, err.Error(), file, "names the file")
	assert.Contains(t, err.Error(), "defver 2")
}

// TEST1993: clearing a manifest version's cache empties its folder and removes
// the folders the shared layout before it kept in the registry's folder; other
// manifest versions' folders and the stored charter stay.
func Test1993_clearing_empties_one_version_and_removes_the_old_shared_folders(t *testing.T) {
	registryDir := filepath.Join(t.TempDir(), "example-fabric")
	v11 := versionDir(registryDir, 11)
	v10 := versionDir(registryDir, 10)
	storeTestCap(t, sharedEntryFile(t, v11), sharedEntryVariant(t, "eleven"))
	storeTestCap(t, sharedEntryFile(t, v10), sharedEntryVariant(t, "ten"))
	require.NoError(t, os.WriteFile(filepath.Join(v11, manifestFile), []byte("{}"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(v11, ".manifest.json.1-0.tmp"), []byte("half"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(registryDir, "charter.json"), []byte("{}"), 0o644))
	for _, legacy := range legacyFolders {
		require.NoError(t, os.MkdirAll(filepath.Join(registryDir, legacy, "ab"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(registryDir, legacy, "ab", "1.json"), []byte("{}"), 0o644))
	}

	require.NoError(t, clearCacheFolder(v11))

	for _, kind := range kindFolders {
		folder := filepath.Join(v11, kind)
		assert.DirExists(t, folder, "%s stays", kind)
		left, err := os.ReadDir(folder)
		require.NoError(t, err)
		assert.Empty(t, left, "%s is empty", kind)
	}
	top, err := os.ReadDir(v11)
	require.NoError(t, err)
	assert.Len(t, top, len(kindFolders), "only the kinds' folders are left")
	for _, legacy := range legacyFolders {
		assert.NoDirExists(t, filepath.Join(registryDir, legacy), "the old shared %s folder is removed", legacy)
	}
	pinned, err := loadPinnedEntries(v10, sharedEntryManifest(t, 10))
	require.NoError(t, err)
	assert.Len(t, pinned.caps, 1, "manifest 10's cache stays")
	assert.FileExists(t, filepath.Join(registryDir, "charter.json"), "the charter stays")
}

// mediaIndexLibraries are the capdag libraries whose written media index of
// the fixture manifest is in testdata/media_index, by name.
var mediaIndexLibraries = []string{"rs", "go", "py", "objc"}

// mediaIndexFixture is a file of testdata/media_index: the manifest file every
// capdag library's media index fixture was written for (manifest 13, naming a
// file type, two live feeds and a content-only JSON record), or the index one
// library wrote for it.
func mediaIndexFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "media_index", name))
	require.NoError(t, err)
	return data
}

// keptManifest is the fixture manifest, kept in cacheDir as a fetched manifest
// is, as read from there, and the file it is kept in.
func keptManifest(t *testing.T, cacheDir string) (*media.Manifest, string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(cacheDir, 0o755))
	body := mediaIndexFixture(t, "manifest.json")
	file := filepath.Join(cacheDir, manifestFile)
	require.NoError(t, os.WriteFile(file, body, 0o644))
	var manifest media.Manifest
	require.NoError(t, json.Unmarshal(body, &manifest))
	return &manifest, file
}

// keptManifestIndex is the media index of the fixture manifest.
func keptManifestIndex() *MediaIndex {
	return &MediaIndex{
		FileTypes: []pinnedMedia{{urn: "media:enc=utf8;ext=csv;fmt=csv;list;record", defver: 2}},
		LiveFeeds: []pinnedMedia{
			{urn: "media:audio;live;microphone", defver: 1},
			{urn: "media:live;market-quotes", defver: 3},
		},
	}
}

// withMedia is manifest with one more media entry.
func withMedia(manifest *media.Manifest, entry string, defver uint32) *media.Manifest {
	more := media.EmptyManifest(manifest.Version)
	for name, pinned := range manifest.Media {
		more.Media[name] = pinned
	}
	more.Media[entry] = defver
	return more
}

// TEST7186: the media index of a manifest (its file types and its live feeds)
// is worked out once and kept beside it, in its version's folder; read back
// while that manifest file is unchanged, its media URNs are not parsed again; a
// manifest file that changed (fetched again) is read afresh and its index
// replaced; a manifest made in memory, with no file, leaves nothing behind;
// the file types an older release kept are neither read nor removed
func Test7186_the_media_index_is_kept_beside_the_manifest_it_was_read_from(t *testing.T) {
	cacheDir := versionDir(t.TempDir(), 13)
	manifest, file := keptManifest(t, cacheDir)
	indexFile := filepath.Join(cacheDir, mediaIndexFile)
	older := filepath.Join(cacheDir, "file_types.json")
	require.NoError(t, os.WriteFile(older, []byte("an older release's file types"), 0o644))

	got, err := mediaIndexOf(cacheDir, file, manifest)
	require.NoError(t, err)
	assert.Equal(t, keptManifestIndex(), got)
	assert.FileExists(t, indexFile, "the media index is kept beside the manifest")

	// The same manifest file, with an entry that is no media URN in the
	// manifest held in memory: the kept answer is given, so no URN of the
	// manifest was parsed.
	unparsable := withMedia(manifest, "not a media urn", 1)
	got, err = mediaIndexOf(cacheDir, file, unparsable)
	require.NoError(t, err)
	assert.Equal(t, keptManifestIndex(), got)

	// The manifest file changed: the kept index is not its own, and is worked
	// out again and replaced.
	more := withMedia(manifest, "media:live;random-numbers", 4)
	body, err := json.Marshal(more)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, body, 0o644))
	got, err = mediaIndexOf(cacheDir, file, more)
	require.NoError(t, err, "read afresh")
	assert.Len(t, got.LiveFeeds, 3)
	var kept map[string]any
	require.NoError(t, json.Unmarshal(mediaIndexFileBytes(t, indexFile), &kept))
	assert.Len(t, kept["live_feeds"], 3, "the kept index is replaced")
	body, err = json.Marshal(unparsable)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, body, 0o644))
	_, err = mediaIndexOf(cacheDir, file, unparsable)
	require.Error(t, err, "a manifest file that changed is read afresh")
	assert.Equal(t, ErrParse, kindOf(err), "%v", err)
	assert.Contains(t, err.Error(), "'not a media urn'")
	assert.Equal(t, "an older release's file types", string(mediaIndexFileBytes(t, older)), "left alone")

	memoryDir := versionDir(t.TempDir(), 13)
	require.NoError(t, os.MkdirAll(memoryDir, 0o755))
	got, err = mediaIndexOf(memoryDir, "", manifest)
	require.NoError(t, err)
	assert.Equal(t, keptManifestIndex(), got)
	assert.NoFileExists(t, filepath.Join(memoryDir, mediaIndexFile), "nothing is kept for a manifest with no file")
}

// mediaIndexFileBytes is the content of the file at path.
func mediaIndexFileBytes(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return data
}

// TEST7187: a kept media index that cannot be read is an error naming its
// file, never worked out again in silence: one that does not parse, and one
// that lacks a field (as the file types an older release kept do)
func Test7187_a_corrupt_kept_media_index_is_an_error_naming_the_file(t *testing.T) {
	cacheDir := versionDir(t.TempDir(), 13)
	manifest, file := keptManifest(t, cacheDir)
	indexFile := filepath.Join(cacheDir, mediaIndexFile)
	var written map[string]any
	require.NoError(t, json.Unmarshal(mediaIndexFixture(t, "rs.json"), &written))
	lacking, err := json.Marshal(map[string]any{"manifest_sha256": written["manifest_sha256"], "file_types": []any{}})
	require.NoError(t, err)
	for _, corrupt := range []string{`{"manifest_sha256": "ab`, string(lacking)} {
		require.NoError(t, os.WriteFile(indexFile, []byte(corrupt), 0o644))
		_, err := mediaIndexOf(cacheDir, file, manifest)
		require.Error(t, err, "a corrupt file is an error")
		assert.Equal(t, ErrCache, kindOf(err), "%v", err)
		assert.Contains(t, err.Error(), indexFile, "names the file")
		assert.Contains(t, err.Error(), "corrupt")
		assert.Equal(t, corrupt, string(mediaIndexFileBytes(t, indexFile)), "the file is left for whoever reads the error")
	}
}

// TEST7405: every capdag library reads the media index any of them wrote: each
// one's index of the fixture manifest is read back, not worked out again, and
// gives the same file types and live feeds; and the index this library writes
// is the one its fixture holds, byte for byte
func Test7405_every_library_reads_the_media_index_any_of_them_wrote(t *testing.T) {
	for _, library := range mediaIndexLibraries {
		cacheDir := versionDir(t.TempDir(), 13)
		manifest, file := keptManifest(t, cacheDir)
		require.NoError(t, os.WriteFile(filepath.Join(cacheDir, mediaIndexFile), mediaIndexFixture(t, library+".json"), 0o644))
		// An entry that is no media URN in the manifest held in memory: only
		// an index read back answers.
		got, err := mediaIndexOf(cacheDir, file, withMedia(manifest, "not a media urn", 1))
		require.NoError(t, err, "the index %s wrote is read", library)
		assert.Equal(t, keptManifestIndex(), got, "the index %s wrote", library)
	}

	cacheDir := versionDir(t.TempDir(), 13)
	manifest, file := keptManifest(t, cacheDir)
	_, err := mediaIndexOf(cacheDir, file, manifest)
	require.NoError(t, err)
	assert.Equal(t, string(mediaIndexFixture(t, "go.json")),
		string(mediaIndexFileBytes(t, filepath.Join(cacheDir, mediaIndexFile))),
		"the Go library writes the index its fixture holds")
}

// endsOnNodes are the nodes the ends-on fixtures answer: one whose two parts
// end on two definitions, one that ends on itself, one with a part no
// definition is (jpeg), and `media:`, which is no published definition.
var endsOnNodes = []string{
	"media:enc=utf8;ext=csv;fmt=csv;?list;record",
	"media:ext=pdf;pdf",
	"media:ext=jpeg|png;image",
	"media:",
}

// endsOnFixture is a file of testdata/ends_on: the manifest file every capdag
// library's ends-on fixture was worked out for (manifest 13: a CSV record with
// and without list, a PDF, a PNG and `media:`), or the answers one library
// kept for endsOnNodes.
func endsOnFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "ends_on", name))
	require.NoError(t, err)
	return data
}

// endsOnManifest is the ends-on fixture manifest, kept in cacheDir as a
// fetched manifest is, as read from there, and the file it is kept in.
func endsOnManifest(t *testing.T, cacheDir string) (*media.Manifest, string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(cacheDir, 0o755))
	body := endsOnFixture(t, "manifest.json")
	file := filepath.Join(cacheDir, manifestFile)
	require.NoError(t, os.WriteFile(file, body, 0o644))
	var manifest media.Manifest
	require.NoError(t, json.Unmarshal(body, &manifest))
	return &manifest, file
}

// mediaUrns is each of urns, parsed.
func mediaUrns(t *testing.T, urns ...string) []*urn.MediaUrn {
	t.Helper()
	parsed := make([]*urn.MediaUrn, 0, len(urns))
	for _, text := range urns {
		u, err := urn.NewMediaUrnFromString(text)
		require.NoError(t, err)
		parsed = append(parsed, u)
	}
	return parsed
}

// endsOnTexts is ending with each answer as its URNs' text, in the order the
// model gave them.
func endsOnTexts(ending map[string][]*urn.MediaUrn) map[string][]string {
	texts := make(map[string][]string, len(ending))
	for node, ends := range ending {
		texts[node] = []string{}
		for _, end := range ends {
			texts[node] = append(texts[node], end.String())
		}
	}
	return texts
}

// endsOnAnswers is what the proved endsOn answers for endsOnNodes against the
// fixture manifest's published media, each node that ends on them.
func endsOnAnswers() map[string][]string {
	return map[string][]string{
		"media:enc=utf8;ext=csv;fmt=csv;?list;record": {
			"media:enc=utf8;ext=csv;fmt=csv;record", "media:enc=utf8;ext=csv;fmt=csv;list;record",
		},
		"media:ext=pdf;pdf": {"media:ext=pdf;pdf"},
	}
}

// TEST7443: the proved endsOn's answers for a graph's nodes are worked out once
// per node and kept beside the manifest they were worked out from: the same
// nodes are answered alike with the kept file and without it, and with it the
// manifest's media are not read at all; a node the file does not hold yet is
// worked out and added, the others kept; a manifest file that changed has its
// answers worked out afresh and replaced; a manifest made in memory keeps
// nothing
func Test7443_ends_on_answers_are_kept_beside_the_manifest(t *testing.T) {
	cacheDir := versionDir(t.TempDir(), 13)
	manifest, file := endsOnManifest(t, cacheDir)
	keptFile := filepath.Join(cacheDir, endsOnFile)
	nodes := mediaUrns(t, endsOnNodes...)

	// Without the file: worked out by the model, and the same as the model
	// answers each node itself.
	published, err := publishedMedia(manifest)
	require.NoError(t, err)
	byTheModel := make(map[string][]*urn.MediaUrn)
	for _, node := range nodes {
		if ends, ok := node.EndsOn(published); ok {
			byTheModel[node.String()] = ends
		}
	}
	assert.Equal(t, endsOnAnswers(), endsOnTexts(byTheModel))
	parses := publishedMediaParses.Load()
	_, ending, err := publishedEndsOf(cacheDir, file, manifest, nil, nodes)
	require.NoError(t, err)
	assert.Equal(t, endsOnAnswers(), endsOnTexts(ending))
	assert.Equal(t, parses+1, publishedMediaParses.Load(), "the manifest's media are parsed once")
	assert.FileExists(t, keptFile, "the answers are kept beside the manifest")

	// With the file, in a registry that holds nothing yet, and an entry that
	// is no media URN in the manifest held in memory: the same answers, and no
	// URN of the manifest was parsed.
	unparsable := withMedia(manifest, "not a media urn", 1)
	held, ending, err := publishedEndsOf(cacheDir, file, unparsable, nil, nodes)
	require.NoError(t, err)
	assert.Equal(t, endsOnAnswers(), endsOnTexts(ending))
	assert.Equal(t, parses+1, publishedMediaParses.Load(), "the kept answers are read, the manifest's media are not")

	// A node the file does not hold yet: worked out and added, the others kept.
	png := mediaUrns(t, "media:ext=png;image;png")[0]
	_, ending, err = publishedEndsOf(cacheDir, file, manifest, held, append(append([]*urn.MediaUrn{}, nodes...), png))
	require.NoError(t, err)
	assert.Equal(t, []string{"media:ext=png;image;png"}, endsOnTexts(ending)[png.String()])
	assert.Equal(t, parses+2, publishedMediaParses.Load(), "a node not answered yet is worked out")
	var kept struct {
		EndsOn map[string]*[]string `json:"ends_on"`
	}
	require.NoError(t, json.Unmarshal(mediaIndexFileBytes(t, keptFile), &kept))
	assert.Len(t, kept.EndsOn, len(endsOnNodes)+1, "every node asked about is kept")
	assert.Contains(t, kept.EndsOn, "media:ext=jpeg|png;image")
	assert.Nil(t, kept.EndsOn["media:ext=jpeg|png;image"], "a node that ends on nothing is kept as such")
	_, _, err = publishedEndsOf(cacheDir, file, unparsable, nil, append(append([]*urn.MediaUrn{}, nodes...), png))
	require.NoError(t, err)
	assert.Equal(t, parses+2, publishedMediaParses.Load(), "every one of them is read back")

	// The manifest file changed, and now publishes both shapes of the image
	// node: the kept answers are not its own, and are worked out again and
	// replaced.
	more := withMedia(withMedia(manifest, "media:ext=jpeg;image", 1), "media:ext=png;image", 1)
	body, err := json.Marshal(more)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, body, 0o644))
	_, ending, err = publishedEndsOf(cacheDir, file, more, nil, nodes)
	require.NoError(t, err)
	assert.Equal(t, []string{"media:ext=jpeg;image", "media:ext=png;image"}, endsOnTexts(ending)["media:ext=jpeg|png;image"])
	assert.Equal(t, parses+3, publishedMediaParses.Load(), "a manifest file that changed is read afresh")
	kept.EndsOn = nil
	require.NoError(t, json.Unmarshal(mediaIndexFileBytes(t, keptFile), &kept))
	assert.Len(t, kept.EndsOn, len(endsOnNodes), "the kept answers are replaced")

	memoryDir := versionDir(t.TempDir(), 13)
	require.NoError(t, os.MkdirAll(memoryDir, 0o755))
	_, ending, err = publishedEndsOf(memoryDir, "", manifest, nil, nodes)
	require.NoError(t, err)
	assert.Equal(t, endsOnAnswers(), endsOnTexts(ending))
	assert.NoFileExists(t, filepath.Join(memoryDir, endsOnFile), "nothing is kept for a manifest with no file")
}

// TEST7444: kept ends-on answers that cannot be read are an error naming their
// file and saying how to have them worked out again, never taken for answers
// or worked out again in silence: a file that does not parse, one that lacks a
// field, and one naming what is no media URN
func Test7444_corrupt_kept_ends_on_answers_are_an_error_naming_the_file(t *testing.T) {
	cacheDir := versionDir(t.TempDir(), 13)
	manifest, file := endsOnManifest(t, cacheDir)
	keptFile := filepath.Join(cacheDir, endsOnFile)
	var written map[string]any
	require.NoError(t, json.Unmarshal(endsOnFixture(t, "rs.json"), &written))
	lacking, err := json.Marshal(map[string]any{"manifest_sha256": written["manifest_sha256"]})
	require.NoError(t, err)
	unparsable, err := json.Marshal(map[string]any{
		"manifest_sha256": written["manifest_sha256"],
		"ends_on":         map[string]any{"media:ext=pdf;pdf": []string{"not a media urn"}},
	})
	require.NoError(t, err)
	for _, corrupt := range []string{`{"manifest_sha256": "ab`, string(lacking), string(unparsable)} {
		require.NoError(t, os.WriteFile(keptFile, []byte(corrupt), 0o644))
		_, _, err := publishedEndsOf(cacheDir, file, manifest, nil, mediaUrns(t, endsOnNodes...))
		require.Error(t, err, "corrupt answers are an error")
		assert.Equal(t, ErrCache, kindOf(err), "%v", err)
		assert.Contains(t, err.Error(), keptFile, "names the file")
		assert.Contains(t, err.Error(), "corrupt")
		assert.Contains(t, err.Error(), "remove the file, or run `capdag cache clear`")
		assert.Equal(t, corrupt, string(mediaIndexFileBytes(t, keptFile)), "the file is left for whoever reads the error")
	}
}

// TEST7445: every capdag library reads the ends-on answers any of them kept:
// each one's answers for the fixture nodes are read back, not worked out
// again, and are the same; and the answers this library keeps are the ones its
// fixture holds, byte for byte
func Test7445_every_library_reads_the_ends_on_answers_any_of_them_kept(t *testing.T) {
	parses := publishedMediaParses.Load()
	for _, library := range mediaIndexLibraries {
		cacheDir := versionDir(t.TempDir(), 13)
		manifest, file := endsOnManifest(t, cacheDir)
		require.NoError(t, os.WriteFile(filepath.Join(cacheDir, endsOnFile), endsOnFixture(t, library+".json"), 0o644))
		_, ending, err := publishedEndsOf(cacheDir, file, withMedia(manifest, "not a media urn", 1), nil, mediaUrns(t, endsOnNodes...))
		require.NoError(t, err, "the answers %s kept are read", library)
		assert.Equal(t, endsOnAnswers(), endsOnTexts(ending), "the answers %s kept", library)
	}
	assert.Equal(t, parses, publishedMediaParses.Load(), "every library's answers are read back")

	cacheDir := versionDir(t.TempDir(), 13)
	manifest, file := endsOnManifest(t, cacheDir)
	_, _, err := publishedEndsOf(cacheDir, file, manifest, nil, mediaUrns(t, endsOnNodes...))
	require.NoError(t, err)
	assert.Equal(t, string(endsOnFixture(t, "go.json")),
		string(mediaIndexFileBytes(t, filepath.Join(cacheDir, endsOnFile))),
		"the Go library keeps the answers its fixture holds")
}

// TEST7436: a live media definition says which way its feed runs: one with
// no direction, or another than in or out, is an error naming it; a live
// source is listed by LiveSourceDefs and not by LiveOutputDefs, a live output
// the other way round.
func Test7436_a_live_definition_says_which_way_its_feed_runs(t *testing.T) {
	const record = "media:enc=utf8;fmt=json;record"
	live := func(mediaURN string, metadata map[string]any) media.StoredMediaDef {
		return media.StoredMediaDef{
			Urn:       mediaURN,
			Version:   1,
			MediaType: "application/x-live-feed-reference",
			Title:     mediaURN + " feed",
			Metadata:  metadata,
		}
	}

	registry := NewForTest()
	require.NoError(t, registry.AddSpec(live("media:live;quiet", map[string]any{"content": record})))
	_, err := registry.LiveSourceDefs()
	require.Error(t, err, "a live definition with no direction is refused")
	assert.Contains(t, err.Error(), "live media def 'media:live;quiet' says no direction its feed runs")

	registry = NewForTest()
	require.NoError(t, registry.AddSpec(live("media:live;sideways", map[string]any{"direction": "both", "content": record})))
	_, err = registry.LiveOutputDefs()
	require.Error(t, err, "another direction is refused")
	assert.Contains(t, err.Error(), "both")

	registry = NewForTest()
	require.NoError(t, registry.AddSpec(live("media:audio;live;microphone", map[string]any{"direction": "in", "content": "media:audio;audio-frames;pcm"})))
	require.NoError(t, registry.AddSpec(live("media:live;socket", map[string]any{"direction": "out", "content": record})))
	sources, err := registry.LiveSourceDefs()
	require.NoError(t, err)
	require.Len(t, sources, 1, "a live output is no source")
	assert.Equal(t, "media:audio;live;microphone", sources[0].Urn)
	outputs, err := registry.LiveOutputDefs()
	require.NoError(t, err)
	require.Len(t, outputs, 1, "a live source is no output")
	assert.Equal(t, "media:live;socket", outputs[0].Urn)
	assert.Equal(t, record, outputs[0].Content)
}

// TEST7404: the media of the pinned manifest are read once to tell its live
// feeds and its file types: asking for the live feeds and the file types
// again, any number of times, reads none of them again. A manifest whose media
// changed is read again, once, and answers with its new feed.
func Test7404_the_live_feeds_of_a_manifest_are_read_from_it_once(t *testing.T) {
	registry := NewForTest()
	feed := func(mediaURN, content string) media.StoredMediaDef {
		return media.StoredMediaDef{
			Urn:       mediaURN,
			Version:   1,
			MediaType: "application/x-live-feed-reference",
			Title:     mediaURN + " feed",
			Metadata:  map[string]any{"direction": "in", "content": content},
		}
	}
	content := func(mediaURN string, extensions ...string) media.StoredMediaDef {
		return media.StoredMediaDef{Urn: mediaURN, Version: 1, MediaType: "audio/x-raw", Title: mediaURN, Extensions: extensions}
	}
	require.NoError(t, registry.AddSpec(feed("media:audio;live;microphone", "media:audio;audio-frames;pcm")))
	require.NoError(t, registry.AddSpec(content("media:audio;audio-frames;pcm")))
	require.NoError(t, registry.AddSpec(content("media:enc=utf8;ext=csv;fmt=csv;list;record", "csv")))
	assert.Equal(t, 0, registry.MediaIndexReadsForTest(), "nothing has asked yet")

	for range 5 {
		defs, err := registry.LiveSourceDefs()
		require.NoError(t, err)
		assert.Len(t, defs, 1)
		bookends, err := registry.FileTypeBookends()
		require.NoError(t, err)
		assert.Len(t, bookends, 1)
	}
	assert.Equal(t, 1, registry.MediaIndexReadsForTest(), "the manifest's media are read once")

	require.NoError(t, registry.AddSpec(feed("media:live;market-quotes", "media:audio;audio-frames;pcm")))
	for range 5 {
		defs, err := registry.LiveSourceDefs()
		require.NoError(t, err)
		assert.Len(t, defs, 2, "the new feed is the manifest's")
	}
	assert.Equal(t, 2, registry.MediaIndexReadsForTest(), "a manifest whose media changed is read again, once")
}

func seededAlias(name string) media.StoredAlias {
	return media.StoredAlias{Name: name, Target: "media:enc=utf8;ext=txt", Version: 3}
}

// TEST7300: a batch of aliases holding one whose name is not an alias name is
// refused, naming it, and nothing of the batch is cached; a valid name is held
// under its normalized (lower-case) name.
func Test7300_AddAliasesRefusesAnInvalidNameAndCachesNothing(t *testing.T) {
	registry := NewForTest()
	for _, bad := range []string{"a:b", "a b"} {
		err := registry.AddAliasesToCache([]media.StoredAlias{seededAlias("Pdf2Text"), seededAlias(bad)})
		require.Error(t, err)
		var regErr *Error
		require.ErrorAs(t, err, &regErr)
		assert.Equal(t, ErrValidation, regErr.Kind)
		assert.Contains(t, err.Error(), "'"+bad+"'")
		_, held, _ := registry.ResolveAliasCached("pdf2text")
		assert.False(t, held, "nothing of a refused batch is cached")
		assert.Empty(t, registry.cachedAliases)
	}
	require.NoError(t, registry.AddAliasesToCache([]media.StoredAlias{seededAlias("Pdf2Text")}))
	for _, asked := range []string{"pdf2text", "PDF2TEXT"} {
		target, held, err := registry.ResolveAliasCached(asked)
		require.NoError(t, err)
		assert.True(t, held)
		assert.Equal(t, "media:enc=utf8;ext=txt", target)
	}
}

// TEST7301: inserting one alias whose name is not an alias name is refused,
// naming it, with nothing cached or listed; a valid name is held, and listed
// in the manifest at its version, under its normalized name.
func Test7301_InsertAliasRefusesAnInvalidNameAndKeysTheNormalizedName(t *testing.T) {
	registry := NewForTest()
	err := registry.InsertCachedAliasForTest(seededAlias("a:b"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "'a:b'")
	assert.Empty(t, registry.cachedAliases)
	assert.NotContains(t, registry.manifest.Aliases, "a:b")

	require.NoError(t, registry.InsertCachedAliasForTest(seededAlias("Shout")))
	stored, held := registry.cachedAliases["shout"]
	assert.True(t, held)
	assert.Equal(t, "shout", stored.Name, "the alias is held under its normalized name")
	assert.Len(t, registry.cachedAliases, 1)
	defver, err := registry.AliasDefverFor("shout")
	require.NoError(t, err)
	assert.Equal(t, uint32(3), defver)
}

// TEST7302: a cap added to the cache is held, and listed in the manifest at
// the pinned version, under its URN's canonical text, however the URN was
// written.
func Test7302_ACapIsKeyedByItsUrnsCanonicalText(t *testing.T) {
	registry := NewForTest()
	written := `cap:shout;out="media:enc=utf8";in="media:enc=utf8"`
	capUrn, err := urn.NewCapUrnFromString(written)
	require.NoError(t, err)
	canonical := capUrn.String()
	require.NotEqual(t, written, canonical, "the URN is written non-canonically")
	registry.AddCapsToCache([]*cap.Cap{cap.NewCap(capUrn, "Shout", []string{"shout"})})
	held, ok := registry.cachedCaps[canonical]
	require.True(t, ok, "the cap is held under its canonical text")
	assert.Equal(t, registry.ManifestVersion(), held.Version)
	defver, err := registry.CapDefverFor(written)
	require.NoError(t, err)
	assert.Equal(t, registry.ManifestVersion(), defver)
}

// TEST7303: a media definition whose URN does not parse is refused, naming
// it, and nothing is cached.
func Test7303_InsertMediaDefRefusesAnUnparseableUrn(t *testing.T) {
	registry := NewForTest()
	before := len(registry.cachedSpecs)
	err := registry.AddSpec(media.StoredMediaDef{Urn: "not a urn", MediaType: "text/plain", Title: "Text"})
	require.Error(t, err)
	var regErr *Error
	require.ErrorAs(t, err, &regErr)
	assert.Equal(t, ErrParse, regErr.Kind)
	assert.Contains(t, err.Error(), "'not a urn'")
	assert.Len(t, registry.cachedSpecs, before)

	seeded := "media:enc=utf8;ext=txt;seeded"
	require.NoError(t, registry.AddSpec(media.StoredMediaDef{Urn: seeded, MediaType: "text/plain", Title: "Text"}))
	def, err := registry.GetCachedMediaDef(seeded)
	require.NoError(t, err)
	assert.Equal(t, registry.ManifestVersion(), def.Version)
}

// TEST7304: a dim whose name is not a dim name is refused, naming it, and
// nothing is cached or listed.
func Test7304_InsertDimRefusesAnInvalidName(t *testing.T) {
	registry := NewForTest()
	for _, bad := range []string{"Language", "lang uage", "1language"} {
		err := registry.InsertCachedDimForTest(testDim(bad, 2, "en"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "'"+bad+"'")
		_, held := registry.GetCachedDim(bad)
		assert.False(t, held)
		assert.NotContains(t, registry.manifest.Dims, bad)
	}
	require.NoError(t, registry.InsertCachedDimForTest(testDim("language", 2, "en")))
	dim, held := registry.GetCachedDim("language")
	require.True(t, held)
	assert.Equal(t, uint32(2), dim.Version)
	defver, err := registry.DimDefverFor("language")
	require.NoError(t, err)
	assert.Equal(t, uint32(2), defver)
}
