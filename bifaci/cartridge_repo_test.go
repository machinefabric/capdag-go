package bifaci

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
)

// testRegistryCap is a whole definition of `capUrn`: its input on stdin
// unless it is void, and the output its URN states unless that is void.
func testRegistryCap(capUrn, title, alias string) cap.Cap {
	parsed, err := urn.NewCapUrnFromString(capUrn)
	if err != nil {
		panic("test fixture: invalid cap URN " + capUrn + ": " + err.Error())
	}
	c := cap.NewCap(parsed, title, []string{alias})
	if in := parsed.InSpec(); in != standard.MediaVoid {
		c.Args = append(c.Args, cap.NewCapArg(in, "input", true, []cap.ArgSource{{Stdin: &in}}))
	}
	if out := parsed.OutSpec(); out != standard.MediaVoid {
		c.AddOutput(*cap.NewCapOutput(out, "output", "What it gives"))
	}
	return *c
}

// formatOf is a package format as the manifest declares it.
func formatOf(format string) *string {
	return &format
}

// primaryPackage is the package `build` installs from; a build that has none
// fails the test.
func primaryPackage(t *testing.T, build *CartridgeBuild) *CartridgeDistributionInfo {
	t.Helper()
	pkg := build.PrimaryPackage()
	if pkg == nil {
		t.Fatalf("the %s build declares no package", build.Platform)
	}
	return pkg
}

// manifestOf is a fabric manifest version as a build records it.
func manifestOf(m uint32) *uint32 { return &m }

// makeTestVersions returns a basic v4.0 versions map for testing
func makeTestVersions(platform string) map[string]CartridgeVersionData {
	return map[string]CartridgeVersionData{
		"1.0.0": {
			ReleaseDate:   "2026-02-07",
			Changelog:     []string{"Initial release"},
			MinAppVersion: "1.0.0",
			Builds: []CartridgeBuild{
				{
					Platform:              platform,
					FabricManifestVersion: manifestOf(23),
					Packages: &[]CartridgeDistributionInfo{{
						Name:   "test-1.0.0.pkg",
						Sha256: "abc123",
						Size:   1000,
						Url:    "https://cartridges.machinefabric.com/test-1.0.0.pkg",
						Format: formatOf("pkg"),
					}},
				},
			},
		},
	}
}

// makeTestRegistry builds a v5.0 registry with one cartridge under
// the release channel — most legacy tests don't care about channel
// semantics, only that an entry exists. Tests that need both channels
// populated use makeTestRegistryChannels.
func makeTestRegistry(id string, entry CartridgeRegistryEntry) CartridgeRegistry {
	return makeTestRegistryChannels(map[string]CartridgeRegistryEntry{id: entry}, nil)
}

// makeTestRegistryChannels builds a registry of this build's schema with explicit
// per-channel maps. Either map can be nil to leave that channel empty.
func makeTestRegistryChannels(
	release map[string]CartridgeRegistryEntry,
	nightly map[string]CartridgeRegistryEntry,
) CartridgeRegistry {
	if release == nil {
		release = map[string]CartridgeRegistryEntry{}
	}
	if nightly == nil {
		nightly = map[string]CartridgeRegistryEntry{}
	}
	return CartridgeRegistry{
		SchemaVersion:     CartridgeRegistrySchemaVersion,
		RegistryVersion:   CartridgeRegistryVersion,
		LastUpdated:       "2026-02-07",
		RegistryURL:       "https://registry.test/cartridges",
		FabricRegistryURL: "https://fabric.test",
		Channels: CartridgeRegistryChannels{
			Release: CartridgeChannelEntries{Cartridges: release},
			Nightly: CartridgeChannelEntries{Cartridges: nightly},
		},
	}
}

// TEST320-335: CartridgeRepoServer and CartridgeRepoClient tests
func Test320_cartridge_info_construction(t *testing.T) {
	cartridge := CartridgeInfo{
		Id:                "testcartridge",
		Name:              "Test Cartridge",
		Version:           "1.0.0",
		Description:       "A test cartridge",
		Author:            "Test Author",
		TeamId:            "TEAM123",
		SignedAt:          "2026-02-07T00:00:00Z",
		MinAppVersion:     "1.0.0",
		PageUrl:           "https://example.com/cartridge",
		Categories:        []string{"test"},
		Tags:              []string{"testing"},
		CapGroups:         []CapGroup{},
		Versions:          makeTestVersions("darwin-arm64"),
		AvailableVersions: []string{"1.0.0"},
	}

	if cartridge.Id != "testcartridge" {
		t.Errorf("Expected id 'testcartridge', got '%s'", cartridge.Id)
	}
	if cartridge.Name != "Test Cartridge" {
		t.Errorf("Expected name 'Test Cartridge', got '%s'", cartridge.Name)
	}
	if cartridge.Version != "1.0.0" {
		t.Errorf("Expected version '1.0.0', got '%s'", cartridge.Version)
	}
}

// TEST321: CartridgeInfo.is_signed() returns true when signature (team_id + signed_at) is present, false when either is empty.
func Test321_cartridge_info_is_signed(t *testing.T) {
	cartridge := CartridgeInfo{
		Id:        "testcartridge",
		Name:      "Test",
		Version:   "1.0.0",
		TeamId:    "TEAM123",
		SignedAt:  "2026-02-07T00:00:00Z",
		CapGroups: []CapGroup{},
	}

	if !cartridge.IsSigned() {
		t.Error("Expected cartridge to be signed")
	}

	cartridge.TeamId = ""
	if cartridge.IsSigned() {
		t.Error("Expected cartridge not to be signed when team_id is empty")
	}

	cartridge.TeamId = "TEAM123"
	cartridge.SignedAt = ""
	if cartridge.IsSigned() {
		t.Error("Expected cartridge not to be signed when signed_at is empty")
	}
}

// TEST12849: a registry is bytes another program wrote, so reading one holds every cap definition in it to the definition rules: a cartridge whose definition breaks one is refused, naming the cartridge, its channel, the cap and the rule; whole definitions are read.
func Test12849_reading_a_registry_holds_its_definitions_to_the_rules(t *testing.T) {
	const compare = `cap:in="media:enc=utf8";compare;out="media:record"`
	entry := func(c cap.Cap) CartridgeRegistryEntry {
		return CartridgeRegistryEntry{
			Name: "Comparer", Description: "d", Author: "a", TeamId: "TEAM123", LatestVersion: "1.0.0",
			Versions:  makeTestVersions("darwin-arm64"),
			CapGroups: []CapGroup{{Name: "default", Caps: []cap.Cap{c}}},
		}
	}
	whole := testRegistryCap(compare, "Compare", "compare")
	if _, err := NewCartridgeRepoServer(makeTestRegistry("comparer", entry(whole))); err != nil {
		t.Fatalf("whole definitions are read: %v", err)
	}
	// The output the cap URN states is not declared (RULE21).
	broken := whole
	broken.Outputs = nil
	_, err := NewCartridgeRepoServer(makeTestRegistry("comparer", entry(broken)))
	if err == nil {
		t.Fatal("a definition that breaks a rule is refused")
	}
	for _, part := range []string{"comparer", "release", "compare", "RULE21"} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("the refusal names %q: %v", part, err)
		}
	}
	// A nightly entry is held to the same rules, and named in its channel.
	_, err = NewCartridgeRepoServer(makeTestRegistryChannels(nil, map[string]CartridgeRegistryEntry{"comparer": entry(broken)}))
	if err == nil || !strings.Contains(err.Error(), "nightly") || !strings.Contains(err.Error(), "RULE21") {
		t.Errorf("a nightly definition that breaks a rule is refused, naming its channel: %v", err)
	}
}

// TEST323: CartridgeRepoServer requires the schema revision this build reads and rejects older.
func Test323_cartridge_repo_server_validate_registry(t *testing.T) {
	registry := makeTestRegistryChannels(nil, nil)
	server, err := NewCartridgeRepoServer(registry)
	if err != nil {
		t.Errorf("Expected no error for schema %s, got %v", CartridgeRegistrySchemaVersion, err)
	}
	if server == nil {
		t.Error("Expected server to be created")
	}

	oldRegistry := CartridgeRegistry{
		SchemaVersion: "6.0",
		LastUpdated:   "2026-02-07",
		Channels: CartridgeRegistryChannels{
			Release: CartridgeChannelEntries{Cartridges: map[string]CartridgeRegistryEntry{}},
			Nightly: CartridgeChannelEntries{Cartridges: map[string]CartridgeRegistryEntry{}},
		},
	}
	server, err = NewCartridgeRepoServer(oldRegistry)
	if err == nil {
		t.Error("Expected error for v6.0 schema")
	} else if !strings.Contains(err.Error(), CartridgeRegistrySchemaVersion) {
		t.Errorf("the refusal names the schema it reads: %v", err)
	}
	if server != nil {
		t.Error("Expected no server to be created for v6.0")
	}

	// A manifest from a different registry regime version is rejected too.
	wrongVersion := makeTestRegistry("cart", CartridgeRegistryEntry{})
	wrongVersion.RegistryVersion = CartridgeRegistryVersion + 1
	server, err = NewCartridgeRepoServer(wrongVersion)
	if err == nil {
		t.Error("Expected error for a mismatched cartridge registry version")
	}
	if server != nil {
		t.Error("Expected no server for a mismatched cartridge registry version")
	}
}

// TEST324: CartridgeRepoServer transforms a v4.0 entry into a flat CartridgeInfo, preserving cap_groups verbatim.
func Test324_cartridge_repo_server_transform_to_array(t *testing.T) {
	versions := makeTestVersions("darwin-arm64")
	entry := CartridgeRegistryEntry{
		Name:          "Test Cartridge",
		Description:   "A test cartridge",
		Author:        "Test Author",
		PageUrl:       "https://example.com",
		TeamId:        "TEAM123",
		MinAppVersion: "1.0.0",
		CapGroups:     []CapGroup{},
		Categories:    []string{"test"},
		Tags:          []string{"testing"},
		LatestVersion: "1.0.0",
		Versions:      versions,
	}

	registry := makeTestRegistry("testcartridge", entry)
	server, err := NewCartridgeRepoServer(registry)
	if err != nil {
		t.Fatalf("Failed to create server: %v", err)
	}

	arr, err := server.TransformToCartridgeArray()
	if err != nil {
		t.Fatalf("Failed to transform: %v", err)
	}
	if len(arr) != 1 {
		t.Fatalf("Expected 1 cartridge, got %d", len(arr))
	}
	if arr[0].Id != "testcartridge" {
		t.Errorf("Expected id 'testcartridge', got '%s'", arr[0].Id)
	}
	if arr[0].Name != "Test Cartridge" {
		t.Errorf("Expected name 'Test Cartridge', got '%s'", arr[0].Name)
	}
	if arr[0].Version != "1.0.0" {
		t.Errorf("Expected version '1.0.0', got '%s'", arr[0].Version)
	}
	// The version's build for a darwin-arm64 host at manifest 23
	build := arr[0].buildForHost(arr[0].Version, "darwin-arm64", nil, 23)
	if build == nil {
		t.Fatal("Expected build for darwin-arm64")
	}
	if primaryPackage(t, build).Name != "test-1.0.0.pkg" {
		t.Errorf("Expected package name 'test-1.0.0.pkg', got '%s'", primaryPackage(t, build).Name)
	}
}

// TEST325: CartridgeRepoServer.get_cartridges() returns all parsed cartridges
func Test325_cartridge_repo_server_get_cartridges(t *testing.T) {
	entry := CartridgeRegistryEntry{
		Name:          "Test Cartridge",
		Description:   "A test cartridge",
		Author:        "Test Author",
		TeamId:        "TEAM123",
		LatestVersion: "1.0.0",
		Versions:      makeTestVersions("darwin-arm64"),
		CapGroups:     []CapGroup{},
	}

	registry := makeTestRegistry("testcartridge", entry)
	server, err := NewCartridgeRepoServer(registry)
	if err != nil {
		t.Fatalf("Failed to create server: %v", err)
	}

	response, err := server.GetCartridges()
	if err != nil {
		t.Fatalf("Failed to get cartridges: %v", err)
	}
	if len(response.Cartridges) != 1 {
		t.Fatalf("Expected 1 cartridge, got %d", len(response.Cartridges))
	}
	if response.Cartridges[0].Id != "testcartridge" {
		t.Errorf("Expected id 'testcartridge', got '%s'", response.Cartridges[0].Id)
	}
}

// TEST326: CartridgeRepoServer.get_cartridge() returns cartridge matching the given ID
func Test326_cartridge_repo_server_get_cartridge_by_id(t *testing.T) {
	entry := CartridgeRegistryEntry{
		Name:          "Test Cartridge",
		Description:   "A test cartridge",
		Author:        "Test Author",
		TeamId:        "TEAM123",
		LatestVersion: "1.0.0",
		Versions:      makeTestVersions("darwin-arm64"),
		CapGroups:     []CapGroup{},
	}

	registry := makeTestRegistry("testcartridge", entry)
	server, err := NewCartridgeRepoServer(registry)
	if err != nil {
		t.Fatalf("Failed to create server: %v", err)
	}

	result, err := server.GetCartridgeById(CartridgeChannelRelease, "testcartridge")
	if err != nil {
		t.Fatalf("Failed to get cartridge: %v", err)
	}
	if result == nil {
		t.Fatal("Expected cartridge to be found in release channel")
	}
	if result.Id != "testcartridge" {
		t.Errorf("Expected id 'testcartridge', got '%s'", result.Id)
	}
	if result.Channel != CartridgeChannelRelease {
		t.Errorf("Expected channel 'release', got '%s'", result.Channel)
	}

	// Same id in the wrong channel must not be found — channels are
	// independent namespaces.
	wrongChannel, err := server.GetCartridgeById(CartridgeChannelNightly, "testcartridge")
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if wrongChannel != nil {
		t.Error("Expected cartridge not to be found in nightly channel")
	}

	notFound, err := server.GetCartridgeById(CartridgeChannelRelease, "nonexistent")
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if notFound != nil {
		t.Error("Expected cartridge not to be found")
	}
}

// TEST327: CartridgeRepoServer.search_cartridges() filters by text query against name and description
func Test327_cartridge_repo_server_search_cartridges(t *testing.T) {
	entry := CartridgeRegistryEntry{
		Name:          "PDF Cartridge",
		Description:   "Process PDF documents",
		Author:        "Test Author",
		TeamId:        "TEAM123",
		LatestVersion: "1.0.0",
		Versions:      makeTestVersions("darwin-arm64"),
		CapGroups:     []CapGroup{},
		Tags:          []string{"document"},
	}

	registry := makeTestRegistry("pdfcartridge", entry)
	server, err := NewCartridgeRepoServer(registry)
	if err != nil {
		t.Fatalf("Failed to create server: %v", err)
	}

	results, err := server.SearchCartridges("pdf")
	if err != nil {
		t.Fatalf("Failed to search: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("Expected 1 result, got %d", len(results))
	}
	if results[0].Id != "pdfcartridge" {
		t.Errorf("Expected id 'pdfcartridge', got '%s'", results[0].Id)
	}

	noMatch, err := server.SearchCartridges("nonexistent")
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if len(noMatch) != 0 {
		t.Errorf("Expected 0 results, got %d", len(noMatch))
	}
}

// TEST328: CartridgeRepoServer.get_by_category() filters cartridges by category tag
func Test328_cartridge_repo_server_get_by_category(t *testing.T) {
	entry := CartridgeRegistryEntry{
		Name:          "Doc Cartridge",
		Description:   "Process documents",
		Author:        "Test Author",
		TeamId:        "TEAM123",
		LatestVersion: "1.0.0",
		Versions:      makeTestVersions("darwin-arm64"),
		CapGroups:     []CapGroup{},
		Categories:    []string{"document"},
	}

	registry := makeTestRegistry("doccartridge", entry)
	server, err := NewCartridgeRepoServer(registry)
	if err != nil {
		t.Fatalf("Failed to create server: %v", err)
	}

	results, err := server.GetCartridgesByCategory("document")
	if err != nil {
		t.Fatalf("Failed to get by category: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("Expected 1 result, got %d", len(results))
	}
	if results[0].Id != "doccartridge" {
		t.Errorf("Expected id 'doccartridge', got '%s'", results[0].Id)
	}

	noMatch, err := server.GetCartridgesByCategory("nonexistent")
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if len(noMatch) != 0 {
		t.Errorf("Expected 0 results, got %d", len(noMatch))
	}
}

// TEST329: CartridgeRepoServer.get_suggestions_for_cap() finds cartridges providing a given cap URN
func Test329_cartridge_repo_server_get_by_cap(t *testing.T) {
	capUrn := `cap:in="media:document;ext=pdf";disbind;out="media:disbound-page;list;enc=utf8"`
	entry := CartridgeRegistryEntry{
		Name:          "PDF Cartridge",
		Description:   "Process PDFs",
		Author:        "Test Author",
		TeamId:        "TEAM123",
		LatestVersion: "1.0.0",
		Versions:      makeTestVersions("darwin-arm64"),
		CapGroups: []CapGroup{
			{
				Name: "pdf",
				Caps: []cap.Cap{
					testRegistryCap(capUrn, "Disbind PDF", "disbind"),
				},
			},
		},
	}

	registry := makeTestRegistry("pdfcartridge", entry)
	server, err := NewCartridgeRepoServer(registry)
	if err != nil {
		t.Fatalf("Failed to create server: %v", err)
	}

	results, err := server.GetCartridgesByCap(capUrn)
	if err != nil {
		t.Fatalf("Failed to get by cap: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("Expected 1 result, got %d", len(results))
	}
	if results[0].Id != "pdfcartridge" {
		t.Errorf("Expected id 'pdfcartridge', got '%s'", results[0].Id)
	}

	// Same cap URN, same in/out, same op, but the out-spec's tags appear
	// in a different declared order. Tagged-URN equivalence treats them
	// as identical, so the lookup must still resolve.
	reorderedUrn := `cap:in="media:document;ext=pdf";disbind;out="media:list;disbound-page;enc=utf8"`
	reordered, err := server.GetCartridgesByCap(reorderedUrn)
	if err != nil {
		t.Fatalf("Failed to get by reordered cap: %v", err)
	}
	if len(reordered) != 1 {
		t.Fatalf("Expected 1 result for tag-reordered request, got %d", len(reordered))
	}

	// Well-formed but no candidate in the registry matches it.
	noMatch, err := server.GetCartridgesByCap(`cap:in="media:bogus";nope;out="media:nonexistent"`)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if len(noMatch) != 0 {
		t.Errorf("Expected 0 results, got %d", len(noMatch))
	}
}

// TEST330: CartridgeRepoClient updates its local cache, keyed by
// (channel, id) so the same id can independently coexist in both
// channels.
func Test330_cartridge_repo_client_update_cache(t *testing.T) {
	repo := NewCartridgeRepo(3600)

	registry := &CartridgeRegistryResponse{
		Cartridges: []CartridgeInfo{
			{
				Id:        "testcartridge",
				Name:      "Test Cartridge",
				Version:   "1.0.0",
				TeamId:    "TEAM123",
				SignedAt:  "2026-02-07",
				CapGroups: []CapGroup{},
				Versions:  makeTestVersions("darwin-arm64"),
				Channel:   CartridgeChannelRelease,
			},
		},
	}

	if err := repo.updateCache("https://example.com/cartridges", registry); err != nil {
		t.Fatalf("updateCache must succeed for a well-formed registry: %v", err)
	}

	cartridge := repo.GetCartridge(CartridgeChannelRelease, "testcartridge")
	if cartridge == nil {
		t.Fatal("Expected cartridge to be found in release channel")
	}
	if cartridge.Id != "testcartridge" {
		t.Errorf("Expected id 'testcartridge', got '%s'", cartridge.Id)
	}
	// Same id in nightly is absent — channels are independent.
	if repo.GetCartridge(CartridgeChannelNightly, "testcartridge") != nil {
		t.Error("Expected cartridge not to be found in nightly channel")
	}
}

// TEST331: CartridgeRepoClient.GetSuggestionsForCap() returns cartridge
// suggestions and propagates the source channel onto each suggestion.
func Test331_cartridge_repo_client_get_suggestions(t *testing.T) {
	repo := NewCartridgeRepo(3600)

	capUrn := `cap:in="media:document;ext=pdf";disbind;out="media:disbound-page;list;enc=utf8"`
	registry := &CartridgeRegistryResponse{
		Cartridges: []CartridgeInfo{
			{
				Id:      "pdfcartridge",
				Name:    "PDF Cartridge",
				Version: "1.0.0",
				TeamId:  "TEAM123",
				PageUrl: "https://example.com/pdf",
				CapGroups: []CapGroup{
					{
						Name: "pdf",
						Caps: []cap.Cap{
							testRegistryCap(capUrn, "Disbind PDF", "disbind"),
						},
					},
				},
				Versions: makeTestVersions("darwin-arm64"),
				Channel:  CartridgeChannelNightly,
			},
		},
	}

	if err := repo.updateCache("https://example.com/cartridges", registry); err != nil {
		t.Fatalf("updateCache must succeed for a well-formed registry: %v", err)
	}

	suggestions := repo.GetSuggestionsForCap(capUrn)
	if len(suggestions) != 1 {
		t.Fatalf("Expected 1 suggestion, got %d", len(suggestions))
	}
	if suggestions[0].CartridgeId != "pdfcartridge" {
		t.Errorf("Expected cartridge_id 'pdfcartridge', got '%s'", suggestions[0].CartridgeId)
	}
	if suggestions[0].Channel != CartridgeChannelNightly {
		t.Errorf("Expected channel 'nightly', got '%s'", suggestions[0].Channel)
	}
	// suggestions[0].CapUrn is the canonical (normalized) form. Compare
	// via tagged-URN equivalence rather than string equality so a
	// tag-order difference between request and canonical form is OK.
	requested, perr := urn.NewCapUrnFromString(capUrn)
	if perr != nil {
		t.Fatalf("test fixture cap URN must parse: %v", perr)
	}
	returned, perr := urn.NewCapUrnFromString(suggestions[0].CapUrn)
	if perr != nil {
		t.Fatalf("returned cap URN must parse: %v", perr)
	}
	if !returned.IsEquivalent(requested) {
		t.Errorf("Expected equivalent cap URN; got '%s' vs '%s'", suggestions[0].CapUrn, capUrn)
	}
}

// TEST332: CartridgeRepoClient.GetCartridge() retrieves by (channel, id).
func Test332_cartridge_repo_client_get_cartridge(t *testing.T) {
	repo := NewCartridgeRepo(3600)

	registry := &CartridgeRegistryResponse{
		Cartridges: []CartridgeInfo{
			{
				Id:        "testcartridge",
				Name:      "Test Cartridge",
				Version:   "1.0.0",
				CapGroups: []CapGroup{},
				Versions:  makeTestVersions("darwin-arm64"),
				Channel:   CartridgeChannelRelease,
			},
		},
	}

	if err := repo.updateCache("https://example.com/cartridges", registry); err != nil {
		t.Fatalf("updateCache must succeed for a well-formed registry: %v", err)
	}

	cartridge := repo.GetCartridge(CartridgeChannelRelease, "testcartridge")
	if cartridge == nil {
		t.Fatal("Expected cartridge to be found")
	}
	if cartridge.Id != "testcartridge" {
		t.Errorf("Expected id 'testcartridge', got '%s'", cartridge.Id)
	}

	notFound := repo.GetCartridge(CartridgeChannelRelease, "nonexistent")
	if notFound != nil {
		t.Error("Expected cartridge not to be found")
	}
}

// TEST333: CartridgeRepoClient.get_all_caps() returns aggregate cap URNs from all cached cartridges
func Test333_cartridge_repo_client_get_all_caps(t *testing.T) {
	repo := NewCartridgeRepo(3600)

	cap1 := `cap:in="media:document;ext=pdf";disbind;out="media:disbound-page;list;enc=utf8"`
	cap2 := `cap:in="media:txt;enc=utf8";disbind;out="media:disbound-page;list;enc=utf8"`

	registry := &CartridgeRegistryResponse{
		Cartridges: []CartridgeInfo{
			{
				Id:      "cartridge1",
				Name:    "Cartridge 1",
				Version: "1.0.0",
				CapGroups: []CapGroup{
					{Name: "g", Caps: []cap.Cap{testRegistryCap(cap1, "Cap 1", "x")}},
				},
				Versions: makeTestVersions("darwin-arm64"),
				Channel:  CartridgeChannelRelease,
			},
			{
				Id:      "cartridge2",
				Name:    "Cartridge 2",
				Version: "1.0.0",
				CapGroups: []CapGroup{
					{Name: "g", Caps: []cap.Cap{testRegistryCap(cap2, "Cap 2", "x")}},
				},
				Versions: makeTestVersions("darwin-arm64"),
				Channel:  CartridgeChannelRelease,
			},
		},
	}

	if err := repo.updateCache("https://example.com/cartridges", registry); err != nil {
		t.Fatalf("updateCache must succeed for a well-formed registry: %v", err)
	}

	// URNs are opaque: caps are stored in normalized form, so we compare
	// using parsed-URN equivalence rather than string equality.
	caps := repo.GetAllAvailableCaps()
	if len(caps) != 2 {
		t.Fatalf("Expected 2 distinct caps, got %d: %v", len(caps), caps)
	}
	cap1Parsed, _ := urn.NewCapUrnFromString(cap1)
	cap2Parsed, _ := urn.NewCapUrnFromString(cap2)
	capFound1, capFound2 := false, false
	for _, c := range caps {
		parsed, err := urn.NewCapUrnFromString(c)
		if err != nil {
			t.Fatalf("returned cap is not a valid URN: %s: %v", c, err)
		}
		if parsed.IsEquivalent(cap1Parsed) {
			capFound1 = true
		}
		if parsed.IsEquivalent(cap2Parsed) {
			capFound2 = true
		}
	}
	if !capFound1 {
		t.Error("Expected cap1 to be found")
	}
	if !capFound2 {
		t.Error("Expected cap2 to be found")
	}
}

// TEST334: CartridgeRepoClient.needs_sync() returns true when cache TTL has expired
func Test334_cartridge_repo_client_needs_sync(t *testing.T) {
	repo := NewCartridgeRepo(3600)
	urls := []string{"https://example.com/cartridges"}

	if !repo.NeedsSync(urls) {
		t.Error("Expected to need sync with empty cache")
	}

	registry := &CartridgeRegistryResponse{Cartridges: []CartridgeInfo{}}
	if err := repo.updateCache("https://example.com/cartridges", registry); err != nil {
		t.Fatalf("updateCache must succeed for a well-formed registry: %v", err)
	}

	if repo.NeedsSync(urls) {
		t.Error("Expected not to need sync after update")
	}
}

// TEST335: Server creates registry response and client consumes it end-to-end
func Test335_cartridge_repo_server_client_integration(t *testing.T) {
	capUrn := `cap:in="media:test";test;out="media:result"`
	entry := CartridgeRegistryEntry{
		Name:          "Test Cartridge",
		Description:   "A test cartridge",
		Author:        "Test Author",
		PageUrl:       "https://example.com",
		TeamId:        "TEAM123",
		LatestVersion: "1.0.0",
		Versions:      makeTestVersions("darwin-arm64"),
		CapGroups: []CapGroup{
			{
				Name: "test-group",
				Caps: []cap.Cap{
					testRegistryCap(capUrn, "Test Cap", "test"),
				},
				AdapterUrns: []string{"media:test"},
			},
		},
		Categories: []string{"test"},
	}

	registry := makeTestRegistry("testcartridge", entry)
	server, err := NewCartridgeRepoServer(registry)
	if err != nil {
		t.Fatalf("Failed to create server: %v", err)
	}

	response, err := server.GetCartridges()
	if err != nil {
		t.Fatalf("Failed to get cartridges: %v", err)
	}
	if len(response.Cartridges) != 1 {
		t.Fatalf("Expected 1 cartridge, got %d", len(response.Cartridges))
	}

	c := &response.Cartridges[0]
	if c.Id != "testcartridge" {
		t.Errorf("Expected id 'testcartridge', got '%s'", c.Id)
	}
	if !c.IsSigned() {
		t.Error("Expected cartridge to be signed")
	}
	caps := c.IterCaps()
	if len(caps) != 1 {
		t.Fatalf("Expected 1 cap, got %d", len(caps))
	}
	if caps[0].Urn.String() != testRegistryCap(capUrn, "", "x").Urn.String() {
		t.Errorf("Expected cap URN '%s', got '%s'", capUrn, caps[0].Urn)
	}

	// Verify build is accessible
	build := c.buildForHost(c.Version, "darwin-arm64", nil, 23)
	if build == nil {
		t.Fatal("Expected build for darwin-arm64")
	}
	if primaryPackage(t, build).Name != "test-1.0.0.pkg" {
		t.Errorf("Expected package name 'test-1.0.0.pkg', got '%s'", primaryPackage(t, build).Name)
	}
	if primaryPackage(t, build).Sha256 != "abc123" {
		t.Errorf("Expected package sha256 'abc123', got '%s'", primaryPackage(t, build).Sha256)
	}
}

// TEST630: CartridgeRepo creation starts with empty cartridge list.
func Test630_cartridge_repo_creation(t *testing.T) {
	repo := NewCartridgeRepo(3600)
	if len(repo.GetAllCartridges()) != 0 {
		t.Error("Expected empty cartridge list on creation")
	}
}

// TEST631: needs_sync returns true with empty cache and non-empty URLs.
func Test631_needs_sync_empty_cache(t *testing.T) {
	repo := NewCartridgeRepo(3600)
	urls := []string{"https://example.com/cartridges"}
	if !repo.NeedsSync(urls) {
		t.Error("Expected needs_sync to be true with empty cache")
	}
}

// TEST319: A registry response with a malformed cap URN inside cap_groups is refused where it is read, not silently dropped: a cap definition holds a parsed cap URN, so a cartridge entry carrying one that does not parse is not a cartridge entry.
func Test319_update_cache_rejects_malformed_cap_urn(t *testing.T) {
	good := CartridgeInfo{
		Id: "broken", Name: "Broken", Version: "1.0.0",
		CapGroups: []CapGroup{{Name: "g", Caps: []cap.Cap{testRegistryCap("cap:in=media:;x;out=media:", "Bad", "x")}}},
		Versions:  makeTestVersions("darwin-arm64"),
		Channel:   CartridgeChannelRelease,
	}
	data, err := json.Marshal(good)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var read CartridgeInfo
	if err := json.Unmarshal(data, &read); err != nil {
		t.Fatalf("the entry as written reads: %v", err)
	}
	if len(read.IterCaps()) != 1 {
		t.Fatalf("expected one cap, got %d", len(read.IterCaps()))
	}
	broken := strings.Replace(string(data), good.CapGroups[0].Caps[0].Urn.String(), "not a valid urn at all", 1)
	if broken == string(data) {
		t.Fatal("the fixture's URN was not found to break")
	}
	if err := json.Unmarshal([]byte(broken), &read); err == nil {
		t.Fatal("an entry whose cap URN does not parse is refused")
	}
}

// buildIdentityCapGroup builds a single-group cap-group slice with just
// the identity cap — the common fixture shape across channel-isolation
// and walk-order tests.
func buildIdentityCapGroup() []CapGroup {
	return []CapGroup{
		{
			Name: "g",
			Caps: []cap.Cap{
				testRegistryCap("cap:effect=none", "Identity", "identity"),
			},
		},
	}
}

// buildRegistryEntryNamed builds a CartridgeRegistryEntry with the given
// display name, a single version with a darwin-arm64 build, and the
// supplied cap groups.
func buildRegistryEntryNamed(name, version, pkgName string, groups []CapGroup) CartridgeRegistryEntry {
	return CartridgeRegistryEntry{
		Name:          name,
		Description:   "Test Cartridge",
		Author:        "Test Author",
		TeamId:        "TEAM123",
		LatestVersion: version,
		CapGroups:     groups,
		Versions: map[string]CartridgeVersionData{
			version: {
				ReleaseDate: "2026-02-07",
				Builds: []CartridgeBuild{
					{
						Platform:              "darwin-arm64",
						FabricManifestVersion: manifestOf(23),
						Packages: &[]CartridgeDistributionInfo{{
							Name:   pkgName,
							Sha256: "abc123",
							Size:   1000,
							Url:    "https://cartridges.machinefabric.com/" + pkgName,
							Format: formatOf("pkg"),
						}},
					},
				},
			},
		},
	}
}

// TEST300: A cartridge with the same id can independently exist in both channels. Each lookup must return the channel-specific entry.
func Test300_get_cartridge_by_id_channel_isolation(t *testing.T) {
	releaseEntry := buildRegistryEntryNamed("Foo (release)", "1.0.0", "foo-1.0.0.pkg", buildIdentityCapGroup())
	nightlyEntry := buildRegistryEntryNamed("Foo (nightly)", "2.0.0", "foo-2.0.0.pkg", buildIdentityCapGroup())

	registry := makeTestRegistryChannels(
		map[string]CartridgeRegistryEntry{"foocartridge": releaseEntry},
		map[string]CartridgeRegistryEntry{"foocartridge": nightlyEntry},
	)
	server, err := NewCartridgeRepoServer(registry)
	if err != nil {
		t.Fatalf("Failed to create server: %v", err)
	}

	r, err := server.GetCartridgeById(CartridgeChannelRelease, "foocartridge")
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if r == nil {
		t.Fatal("Expected release entry to be found")
	}
	if r.Name != "Foo (release)" {
		t.Errorf("Expected name 'Foo (release)', got '%s'", r.Name)
	}
	if r.Version != "1.0.0" {
		t.Errorf("Expected version '1.0.0', got '%s'", r.Version)
	}
	if r.Channel != CartridgeChannelRelease {
		t.Errorf("Expected channel 'release', got '%s'", r.Channel)
	}

	n, err := server.GetCartridgeById(CartridgeChannelNightly, "foocartridge")
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if n == nil {
		t.Fatal("Expected nightly entry to be found")
	}
	if n.Name != "Foo (nightly)" {
		t.Errorf("Expected name 'Foo (nightly)', got '%s'", n.Name)
	}
	if n.Version != "2.0.0" {
		t.Errorf("Expected version '2.0.0', got '%s'", n.Version)
	}
	if n.Channel != CartridgeChannelNightly {
		t.Errorf("Expected channel 'nightly', got '%s'", n.Channel)
	}
}

// TEST301: Walking both channels produces release entries first.
func Test301_transform_walks_both_channels_release_first(t *testing.T) {
	releaseEntry := buildRegistryEntryNamed("R", "1.0.0", "r-1.0.0.pkg", buildIdentityCapGroup())
	nightlyEntry := buildRegistryEntryNamed("N", "1.0.0", "n-1.0.0.pkg", buildIdentityCapGroup())

	registry := makeTestRegistryChannels(
		map[string]CartridgeRegistryEntry{"foo": releaseEntry},
		map[string]CartridgeRegistryEntry{"bar": nightlyEntry},
	)
	server, err := NewCartridgeRepoServer(registry)
	if err != nil {
		t.Fatalf("Failed to create server: %v", err)
	}

	cartridges, err := server.TransformToCartridgeArray()
	if err != nil {
		t.Fatalf("Failed to transform: %v", err)
	}
	if len(cartridges) != 2 {
		t.Fatalf("Expected 2 cartridges, got %d", len(cartridges))
	}
	channels := []CartridgeChannel{cartridges[0].Channel, cartridges[1].Channel}
	if channels[0] != CartridgeChannelRelease || channels[1] != CartridgeChannelNightly {
		t.Errorf("release entries must come before nightly entries; got %v", channels)
	}
}

// TEST632: A registry cap is the cartridge's cap definition as its manifest declares it: the identity cap reads with its argument and its output, and a cap whose argument or output has no name is not one.
func Test632_deserialize_minimal_registry_cap(t *testing.T) {
	identity, err := cap.IdentityCap()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
	var read cap.Cap
	if err := json.Unmarshal(data, &read); err != nil {
		t.Fatalf("Failed to parse: %v", err)
	}
	if !read.Urn.Equals(identity.Urn) {
		t.Errorf("Expected the identity URN, got '%s'", read.Urn)
	}
	if read.Title != "Identity" || read.PrimaryAlias() != "identity" {
		t.Errorf("Expected title 'Identity' and alias 'identity', got %q %q", read.Title, read.PrimaryAlias())
	}
	if len(read.Args) != 1 || read.Args[0].Name != "input" {
		t.Errorf("Expected the named input argument, got %+v", read.Args)
	}
	if main := read.MainOutput(); main == nil || main.Name != "output" {
		t.Errorf("Expected the named main output, got %+v", main)
	}

	unnamedArg := `{"urn": "cap:effect=none", "title": "Identity", "aliases": ["identity"],
		"args": [{"media_urn": "media:", "required": true, "sources": [{"stdin": "media:"}]}]}`
	if err := json.Unmarshal([]byte(unnamedArg), &read); err == nil {
		t.Error("an argument has a name")
	}
}

// TEST633: A registry cap with a description, named arguments and several outputs parses, each part where the definition holds it.
func Test633_deserialize_rich_registry_cap(t *testing.T) {
	jsonStr := `{
		"urn": "cap:in=\"media:document;ext=pdf\";disbind;out=\"media:enc=utf8;page\"",
		"title": "Disbind PDF",
		"aliases": ["disbind"],
		"cap_description": "Extract each PDF page as plain page text.",
		"args": [
			{
				"media_urn": "media:enc=utf8;file-path",
				"name": "document",
				"required": true,
				"is_sequence": false,
				"sources": [{"stdin": "media:document;ext=pdf"}, {"position": 0}],
				"arg_description": "Path to the PDF file to process"
			}
		],
		"outputs": [
			{
				"media_urn": "media:enc=utf8;page",
				"name": "pages",
				"is_sequence": true,
				"output_description": "One page text per PDF page"
			},
			{
				"media_urn": "media:enc=utf8;outline",
				"name": "outline",
				"optional": true,
				"output_description": "The document's outline, when it has one"
			}
		]
	}`
	var read cap.Cap
	if err := json.Unmarshal([]byte(jsonStr), &read); err != nil {
		t.Fatalf("Failed to parse: %v", err)
	}
	if read.PrimaryAlias() != "disbind" {
		t.Errorf("Expected alias 'disbind', got '%s'", read.PrimaryAlias())
	}
	if read.CapDescription == nil || *read.CapDescription != "Extract each PDF page as plain page text." {
		t.Errorf("Expected cap_description, got %v", read.CapDescription)
	}
	if len(read.Args) != 1 || read.Args[0].Name != "document" || read.Args[0].MediaUrn != "media:enc=utf8;file-path" {
		t.Fatalf("Expected the named document argument, got %+v", read.Args)
	}
	if len(read.Args[0].Sources) != 2 || read.Args[0].Sources[1].Position == nil || *read.Args[0].Sources[1].Position != 0 {
		t.Errorf("Expected the stdin and position sources, got %+v", read.Args[0].Sources)
	}
	main := read.MainOutput()
	if main == nil || main.Name != "pages" || !main.IsSequence {
		t.Fatalf("Expected the main output 'pages', a sequence, got %+v", main)
	}
	if outline := read.OutputNamed("outline"); outline == nil || !outline.Optional {
		t.Errorf("Expected the optional outline output, got %+v", outline)
	}
	if err := cap.ValidateCapDefinition(&read); err != nil {
		t.Errorf("a whole definition: %v", err)
	}
}

// TEST634: A registry cap_group parses with caps + adapter_urns.
func Test634_deserialize_cap_group(t *testing.T) {
	identity, err := cap.IdentityCap()
	if err != nil {
		t.Fatal(err)
	}
	identityJSON, err := json.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
	jsonStr := `{"name": "pdf-formats", "caps": [` + string(identityJSON) + `], "adapter_urns": ["media:document;ext=pdf"]}`
	var group CapGroup
	if err := json.Unmarshal([]byte(jsonStr), &group); err != nil {
		t.Fatalf("Failed to parse: %v", err)
	}
	if group.Name != "pdf-formats" {
		t.Errorf("Expected name 'pdf-formats', got '%s'", group.Name)
	}
	if len(group.Caps) != 1 {
		t.Fatalf("Expected 1 cap, got %d", len(group.Caps))
	}
	if len(group.AdapterUrns) != 1 || group.AdapterUrns[0] != "media:document;ext=pdf" {
		t.Errorf("Expected adapter_urns ['media:document;ext=pdf'], got %v", group.AdapterUrns)
	}
}

// TEST635: CartridgeInfo deserializes the wire shape exactly as returned by /api/cartridges (camelCase top-level + snake_case cap_groups). Null camelCase string fields fall back to empty.
func Test635_deserialize_cartridge_info_wire_shape(t *testing.T) {
	jsonStr := `{
		"id": "pdfcartridge",
		"name": "pdfcartridge",
		"version": "0.179.441",
		"description": "PDF page renderer",
		"author": "https://github.com/machinefabric",
		"pageUrl": "https://github.com/machinefabric/pdfcartridge",
		"teamId": "P336JK947M",
		"signedAt": "2026-04-25T14:53:55Z",
		"minAppVersion": "1.0.0",
		"cap_groups": [
			{
				"name": "pdf-formats",
				"caps": [
					{"urn": "cap:effect=none", "title": "Identity", "aliases": ["identity"], "args": [{"media_urn": "media:", "name": "input", "required": true, "sources": [{"stdin": "media:"}]}], "outputs": [{"media_urn": "media:", "name": "output", "output_description": "The input data, unchanged"}]},
					{"urn": "cap:in=\"media:document;ext=pdf\";disbind;out=\"media:enc=utf8;page\"", "title": "Disbind PDF Into Page Text", "aliases": ["disbind"], "args": [{"media_urn": "media:document;ext=pdf", "name": "document", "required": true, "sources": [{"stdin": "media:document;ext=pdf"}]}], "outputs": [{"media_urn": "media:enc=utf8;page", "name": "pages", "is_sequence": true, "output_description": "The pages"}]}
				],
				"adapter_urns": ["media:document;ext=pdf"]
			}
		],
		"categories": [],
		"tags": [],
		"versions": {},
		"availableVersions": [],
		"channel": "release",
		"registryUrl": "https://test.example/manifest"
	}`
	var cartridge CartridgeInfo
	if err := json.Unmarshal([]byte(jsonStr), &cartridge); err != nil {
		t.Fatalf("Failed to parse: %v", err)
	}
	if cartridge.Id != "pdfcartridge" {
		t.Errorf("Expected id 'pdfcartridge', got '%s'", cartridge.Id)
	}
	if cartridge.TeamId != "P336JK947M" {
		t.Errorf("Expected team_id 'P336JK947M', got '%s'", cartridge.TeamId)
	}
	if len(cartridge.CapGroups) != 1 {
		t.Fatalf("Expected 1 cap group, got %d", len(cartridge.CapGroups))
	}
	if len(cartridge.CapGroups[0].Caps) != 2 {
		t.Fatalf("Expected 2 caps, got %d", len(cartridge.CapGroups[0].Caps))
	}
	if len(cartridge.IterCaps()) != 2 {
		t.Errorf("Expected IterCaps to count 2, got %d", len(cartridge.IterCaps()))
	}
	if cartridge.Channel != CartridgeChannelRelease {
		t.Errorf("Expected channel 'release', got '%s'", cartridge.Channel)
	}
	if cartridge.RegistryUrl != "https://test.example/manifest" {
		t.Errorf("Expected registry_url 'https://test.example/manifest', got '%s'", cartridge.RegistryUrl)
	}
}

// TEST636: CartridgeInfo with null version/description/author still deserializes (the null_as_empty_string deserializer is the only tolerated coercion — every other malformed input is a hard error).
func Test636_deserialize_cartridge_info_with_null_strings(t *testing.T) {
	jsonStr := `{
		"id": "mlxcartridge",
		"name": "MLX Cartridge",
		"version": null,
		"description": null,
		"author": null,
		"cap_groups": [],
		"versions": {},
		"channel": "nightly",
		"registryUrl": "https://test.example/manifest"
	}`
	var cartridge CartridgeInfo
	if err := json.Unmarshal([]byte(jsonStr), &cartridge); err != nil {
		t.Fatalf("Failed to parse: %v", err)
	}
	if cartridge.Version != "" {
		t.Errorf("Expected version '', got '%s'", cartridge.Version)
	}
	if cartridge.Description != "" {
		t.Errorf("Expected description '', got '%s'", cartridge.Description)
	}
	if cartridge.Author != "" {
		t.Errorf("Expected author '', got '%s'", cartridge.Author)
	}
	if len(cartridge.CapGroups) != 0 {
		t.Errorf("Expected empty cap_groups, got %d", len(cartridge.CapGroups))
	}
}

// TEST637: A full /api/cartridges-shaped response with two cartridges and nested cap_groups round-trips through the response wrapper.
func Test637_deserialize_full_registry_response(t *testing.T) {
	jsonStr := `{
		"cartridges": [
			{
				"id": "pdfcartridge",
				"name": "pdfcartridge",
				"version": "0.179.441",
				"description": "PDF",
				"author": "https://github.com/machinefabric",
				"pageUrl": "",
				"teamId": "P336JK947M",
				"signedAt": "2026-04-25T14:53:55Z",
				"minAppVersion": "1.0.0",
				"cap_groups": [
					{
						"name": "pdf-formats",
						"caps": [
							{"urn": "cap:effect=none", "title": "Identity", "aliases": ["identity"], "args": [{"media_urn": "media:", "name": "input", "required": true, "sources": [{"stdin": "media:"}]}], "outputs": [{"media_urn": "media:", "name": "output", "output_description": "The input data, unchanged"}]}
						],
						"adapter_urns": ["media:document;ext=pdf"]
					}
				],
				"categories": [],
				"tags": [],
				"versions": {},
				"availableVersions": [],
				"channel": "release",
				"registryUrl": "https://test.example/manifest"
			},
			{
				"id": "imagecartridge",
				"name": "imagecartridge",
				"version": "0.1.6",
				"description": "image",
				"author": "",
				"teamId": "P336JK947M",
				"signedAt": "2026-04-25T21:53:45Z",
				"minAppVersion": "1.0.0",
				"cap_groups": [
					{
						"name": "image-formats",
						"caps": [
							{"urn": "cap:convert-image;in=\"media:ext=jpeg;image\";out=\"media:ext=png;image\"", "title": "Convert JPEG to PNG", "aliases": ["convert-image-jpeg-to-png"]}
						],
						"adapter_urns": ["media:ext=bmp;image", "media:ext=jpeg;image", "media:ext=png;image", "media:ext=tiff;image", "media:ext=webp;image", "media:ext=gif;image"]
					}
				],
				"categories": [],
				"tags": [],
				"versions": {},
				"availableVersions": [],
				"channel": "nightly",
				"registryUrl": "https://test.example/manifest"
			}
		],
		"total": 2,
		"page": 1,
		"limit": 20,
		"totalPages": 1
	}`
	var response CartridgeRegistryResponse
	if err := json.Unmarshal([]byte(jsonStr), &response); err != nil {
		t.Fatalf("Failed to parse: %v", err)
	}
	if len(response.Cartridges) != 2 {
		t.Fatalf("Expected 2 cartridges, got %d", len(response.Cartridges))
	}
	var img *CartridgeInfo
	for i := range response.Cartridges {
		if response.Cartridges[i].Id == "imagecartridge" {
			img = &response.Cartridges[i]
			break
		}
	}
	if img == nil {
		t.Fatal("Expected to find imagecartridge")
	}
	if len(img.CapGroups) != 1 {
		t.Fatalf("Expected 1 cap group, got %d", len(img.CapGroups))
	}
	if len(img.CapGroups[0].AdapterUrns) != 6 {
		t.Errorf("Expected 6 adapter_urns, got %d", len(img.CapGroups[0].AdapterUrns))
	}
}

// versionWithBuild is the data of version 1.2.3 of a cartridge with one
// build, written as `build` (JSON).
func versionWithBuild(t *testing.T, build string) CartridgeVersionData {
	t.Helper()
	var data CartridgeVersionData
	if err := json.Unmarshal([]byte(`{"releaseDate": "2026-01-01", "builds": [`+build+`]}`), &data); err != nil {
		t.Fatalf("the version data does not parse: %v", err)
	}
	return data
}

// TEST7400: a build that declares no `packages[]` is refused, naming the cartridge, version, build and platform, whatever singular `package` it carries: nothing is installed from `package`.
func Test7400_a_build_without_packages_is_refused_whatever_package_it_carries(t *testing.T) {
	onlyPackage := versionWithBuild(t, `{"platform": "linux-x86_64", "fabricManifestVersion": 23, "glibc": "2.34",
		"package": {"name": "c-1.2.3.deb", "url": "https://x/c-1.2.3.deb", "sha256": "aa", "size": 1}}`)
	if onlyPackage.Builds[0].Packages != nil {
		t.Errorf("an absent packages[] is read as absent, got %v", onlyPackage.Builds[0].Packages)
	}
	if pkg := onlyPackage.Builds[0].PrimaryPackage(); pkg != nil {
		t.Errorf("the singular package is read by no one, got %v", pkg)
	}
	err := validateVersionData("pdfcartridge", "1.2.3", &onlyPackage)
	want := NewParseError("Cartridge pdfcartridge v1.2.3: build[0] (linux-x86_64) declares no `packages`").Error()
	if err == nil || err.Error() != want {
		t.Errorf("expected %q, got %v", want, err)
	}
}

// TEST7401: a build whose `packages[]` is empty is refused, naming the cartridge, version, build and platform, whatever singular `package` it carries.
func Test7401_a_build_with_empty_packages_is_refused(t *testing.T) {
	empty := versionWithBuild(t, `{"platform": "darwin-arm64", "fabricManifestVersion": 23, "packages": [],
		"package": {"name": "c-1.2.3.pkg", "url": "https://x/c-1.2.3.pkg", "sha256": "aa", "size": 1}}`)
	if pkg := empty.Builds[0].PrimaryPackage(); pkg != nil {
		t.Errorf("the singular package is read by no one, got %v", pkg)
	}
	err := validateVersionData("pdfcartridge", "1.2.3", &empty)
	want := NewParseError("Cartridge pdfcartridge v1.2.3: build[0] (darwin-arm64) ships no packages").Error()
	if err == nil || err.Error() != want {
		t.Errorf("expected %q, got %v", want, err)
	}
}

// TEST7402: a build carrying both `packages[]` and the singular `package` is installed from `packages[]`, the host's native format first; the singular `package` is not read.
func Test7402_a_build_with_packages_and_package_uses_packages(t *testing.T) {
	both := versionWithBuild(t, `{"platform": "linux-x86_64", "fabricManifestVersion": 23, "glibc": "2.34",
		"package": {"name": "legacy.deb", "url": "https://x/legacy.deb", "sha256": "dead", "size": 1},
		"packages": [
			{"name": "c.rpm", "url": "https://x/c.rpm", "sha256": "a", "size": 2, "format": "rpm"},
			{"name": "c.deb", "url": "https://x/c.deb", "sha256": "b", "size": 3, "format": "deb"}
		]}`)
	if err := validateVersionData("pdfcartridge", "1.2.3", &both); err != nil {
		t.Fatalf("a build with packages[] is valid: %v", err)
	}
	if pkg := both.Builds[0].PrimaryPackage(); pkg == nil || pkg.Name != "c.deb" {
		t.Errorf("expected c.deb (linux prefers deb), got %v", pkg)
	}
}

// TEST7403: a package that declares no `format` is refused, naming the cartridge, version, build, platform and package, rather than read as a format that is empty.
func Test7403_a_package_without_format_is_refused(t *testing.T) {
	noFormat := versionWithBuild(t, `{"platform": "linux-x86_64", "fabricManifestVersion": 23, "glibc": "2.34",
		"packages": [{"name": "c.deb", "url": "https://x/c.deb", "sha256": "a", "size": 1}]}`)
	if format := (*noFormat.Builds[0].Packages)[0].Format; format != nil {
		t.Errorf("an absent format is read as absent, got %q", *format)
	}
	err := validateVersionData("pdfcartridge", "1.2.3", &noFormat)
	want := NewParseError("Cartridge pdfcartridge v1.2.3: build[0] (linux-x86_64) package[0] declares no `format`").Error()
	if err == nil || err.Error() != want {
		t.Errorf("expected %q, got %v", want, err)
	}
}

// glibcOf is a system's glibc, or the newest a build asks for.
func glibcOf(version string) *string { return &version }

// buildForPlatformWithFormat builds a CartridgeBuild carrying a single
// native-format package, so a resolution test can assert exactly which
// package URL the host gets. Mirrors Rust build_for_platform_with_format.
func buildForPlatformWithFormat(platform, format, pkgName string, fabricManifestVersion uint32) CartridgeBuild {
	var glibc *string
	if strings.HasPrefix(platform, "linux-") {
		glibc = glibcOf("2.34")
	}
	return CartridgeBuild{
		Platform:              platform,
		FabricManifestVersion: &fabricManifestVersion,
		Glibc:                 glibc,
		Packages: &[]CartridgeDistributionInfo{
			{
				Name:   pkgName,
				Sha256: "deadbeef",
				Size:   4242,
				Url:    "https://cartridges.machinefabric.com/" + pkgName,
				Format: formatOf(format),
			},
		},
	}
}

// platformBuild is a (platform, format, pkgName, fabric manifest) build for
// cartridgeWithVersions.
type platformBuild struct {
	platform string
	format   string
	pkgName  string
	manifest uint32
}

// versionSpec is a (version, builds) pair for cartridgeWithVersions, newest-first.
type versionSpec struct {
	version string
	builds  []platformBuild
}

// cartridgeWithVersions constructs a cartridge whose versions/platform-builds
// are fully specified by the caller. `versions` is given newest-first;
// `Version` (the "latest" field) is set to the first entry. Mirrors Rust
// cartridge_with_versions.
func cartridgeWithVersions(id string, versions []versionSpec) CartridgeInfo {
	versionMap := make(map[string]CartridgeVersionData)
	available := make([]string, 0, len(versions))
	for _, vs := range versions {
		available = append(available, vs.version)
		builds := make([]CartridgeBuild, 0, len(vs.builds))
		for _, b := range vs.builds {
			builds = append(builds, buildForPlatformWithFormat(b.platform, b.format, b.pkgName, b.manifest))
		}
		versionMap[vs.version] = CartridgeVersionData{
			ReleaseDate: "2026-02-07",
			Builds:      builds,
		}
	}
	latest := ""
	if len(versions) > 0 {
		latest = versions[0].version
	}
	return CartridgeInfo{
		Id:                id,
		Name:              id,
		Version:           latest,
		TeamId:            "TEAM123",
		SignedAt:          "2026-02-07T00:00:00Z",
		CapGroups:         []CapGroup{},
		Versions:          versionMap,
		AvailableVersions: available,
		Channel:           CartridgeChannelRelease,
		RegistryUrl:       "https://example.com/cartridges",
	}
}

// TEST1849: latest version has a host build → Compatible, resolving to the latest version and that platform's native-format package.
func Test1849_resolve_for_host_compatible_latest(t *testing.T) {
	cartridge := cartridgeWithVersions("c", []versionSpec{
		{version: "1.2.0", builds: []platformBuild{
			{"darwin-arm64", "pkg", "c-1.2.0.pkg", 23},
			{"linux-x86_64", "deb", "c-1.2.0.deb", 23},
		}},
		{version: "1.1.0", builds: []platformBuild{
			{"darwin-arm64", "pkg", "c-1.1.0.pkg", 23},
		}},
	})

	r := cartridge.ResolveForHost("linux-x86_64", glibcOf("2.41"), 23)
	if r.Status != CompatStatusCompatible {
		t.Errorf("Expected Compatible, got %v", r.Status)
	}
	if r.ResolvedVersion != "1.2.0" {
		t.Errorf("Expected resolved version '1.2.0', got '%s'", r.ResolvedVersion)
	}
	pkg := r.ResolvedBuild.PrimaryPackage()
	if pkg == nil || pkg.Name != "c-1.2.0.deb" {
		t.Fatalf("Expected package 'c-1.2.0.deb', got %v", pkg)
	}
	if pkg.Format == nil || *pkg.Format != "deb" {
		t.Errorf("Expected format 'deb', got %v", pkg.Format)
	}
	if r.Reason != "" {
		t.Errorf("Compatible carries no reason, got '%s'", r.Reason)
	}
	if r.HostPlatform != "linux-x86_64" {
		t.Errorf("Expected host platform 'linux-x86_64', got '%s'", r.HostPlatform)
	}
}

// TEST1850: the latest version lacks a host build but an older version has one → CompatibleOutdated, resolving to the older version with a reason naming both the latest and the resolved version.
func Test1850_resolve_for_host_compatible_outdated(t *testing.T) {
	cartridge := cartridgeWithVersions("c", []versionSpec{
		// Latest 1.3.0 ships only macOS.
		{version: "1.3.0", builds: []platformBuild{{"darwin-arm64", "pkg", "c-1.3.0.pkg", 23}}},
		// 1.2.0 still shipped Linux.
		{version: "1.2.0", builds: []platformBuild{
			{"darwin-arm64", "pkg", "c-1.2.0.pkg", 23},
			{"linux-x86_64", "deb", "c-1.2.0.deb", 23},
		}},
		{version: "1.1.0", builds: []platformBuild{{"linux-x86_64", "deb", "c-1.1.0.deb", 23}}},
	})

	r := cartridge.ResolveForHost("linux-x86_64", glibcOf("2.41"), 23)
	if r.Status != CompatStatusCompatibleOutdated {
		t.Errorf("Expected CompatibleOutdated, got %v", r.Status)
	}
	// Newest-with-host-build is 1.2.0, NOT the oldest 1.1.0 that also has it.
	if r.ResolvedVersion != "1.2.0" {
		t.Errorf("Expected resolved version '1.2.0', got '%s'", r.ResolvedVersion)
	}
	if pkg := r.ResolvedBuild.PrimaryPackage(); pkg == nil || pkg.Name != "c-1.2.0.deb" {
		t.Errorf("Expected package 'c-1.2.0.deb', got %v", pkg)
	}
	if r.Reason == "" {
		t.Fatal("outdated carries a reason")
	}
	if !strings.Contains(r.Reason, "1.3.0") {
		t.Errorf("reason must name the latest: %s", r.Reason)
	}
	if !strings.Contains(r.Reason, "1.2.0") {
		t.Errorf("reason must name the resolved: %s", r.Reason)
	}
}

// TEST1851: no version ships a host build → Incompatible, no resolved version/package, reason states the host platform.
func Test1851_resolve_for_host_incompatible(t *testing.T) {
	cartridge := cartridgeWithVersions("c", []versionSpec{
		{version: "1.2.0", builds: []platformBuild{{"darwin-arm64", "pkg", "c-1.2.0.pkg", 23}}},
		{version: "1.1.0", builds: []platformBuild{{"darwin-arm64", "pkg", "c-1.1.0.pkg", 23}}},
	})

	r := cartridge.ResolveForHost("windows-x86_64", glibcOf("2.41"), 23)
	if r.Status != CompatStatusIncompatible {
		t.Errorf("Expected Incompatible, got %v", r.Status)
	}
	if r.ResolvedVersion != "" {
		t.Errorf("Expected no resolved version, got '%s'", r.ResolvedVersion)
	}
	if r.ResolvedBuild != nil {
		t.Errorf("Expected no resolved build, got %v", r.ResolvedBuild)
	}
	if !strings.Contains(r.Reason, "windows-x86_64") {
		t.Errorf("reason must name the host platform: %s", r.Reason)
	}
}

// TEST1852: a host build whose packages[] is empty ships no installer; resolution must SKIP it (not resolve to an un-downloadable version) and fall through to an older usable version.
func Test1852_resolve_for_host_skips_build_with_no_installer(t *testing.T) {
	cartridge := cartridgeWithVersions("c", []versionSpec{
		// Latest has a linux build entry but we strip its installer below.
		{version: "2.0.0", builds: []platformBuild{{"linux-x86_64", "deb", "c-2.0.0.deb", 23}}},
		{version: "1.0.0", builds: []platformBuild{{"linux-x86_64", "deb", "c-1.0.0.deb", 23}}},
	})
	// Make 2.0.0's linux build ship nothing installable.
	v2 := cartridge.Versions["2.0.0"]
	v2.Builds[0].Packages = &[]CartridgeDistributionInfo{}
	cartridge.Versions["2.0.0"] = v2

	r := cartridge.ResolveForHost("linux-x86_64", glibcOf("2.41"), 23)
	// 2.0.0 is skipped (no installer); newest USABLE host build is 1.0.0.
	if r.Status != CompatStatusCompatibleOutdated {
		t.Errorf("Expected CompatibleOutdated, got %v", r.Status)
	}
	if r.ResolvedVersion != "1.0.0" {
		t.Errorf("Expected resolved version '1.0.0', got '%s'", r.ResolvedVersion)
	}
	if pkg := r.ResolvedBuild.PrimaryPackage(); pkg == nil || pkg.Name != "c-1.0.0.deb" {
		t.Errorf("Expected package 'c-1.0.0.deb', got %v", pkg)
	}
}

// TEST7406: a host installs only a build for its own fabric manifest: the newest version built for another manifest is passed over for an older one built for the host's, and a host at the newer manifest takes the newest. A host never installs what it would refuse to attach.
func Test7406_resolve_for_host_passes_over_a_build_for_another_fabric_manifest(t *testing.T) {
	cartridge := cartridgeWithVersions("pdfcartridge", []versionSpec{
		{version: "1.406.0", builds: []platformBuild{
			{"linux-x86_64", "deb", "pdfcartridge-1.406.0.deb", 23},
			{"darwin-arm64", "pkg", "pdfcartridge-1.406.0.pkg", 23},
		}},
		{version: "1.405.1007", builds: []platformBuild{
			{"linux-x86_64", "deb", "pdfcartridge-1.405.1007.deb", 21},
			{"darwin-arm64", "pkg", "pdfcartridge-1.405.1007.pkg", 21},
		}},
	})

	oldHost := cartridge.ResolveForHost("linux-x86_64", glibcOf("2.41"), 21)
	if oldHost.Status != CompatStatusCompatibleOutdated || oldHost.ResolvedVersion != "1.405.1007" {
		t.Fatalf("a host at 21 takes 1.405.1007, outdated; got %v %q", oldHost.Status, oldHost.ResolvedVersion)
	}
	if m := oldHost.ResolvedBuild.FabricManifestVersion; m == nil || *m != 21 {
		t.Errorf("the resolved build records manifest 21, got %v", m)
	}
	if pkg := oldHost.ResolvedBuild.PrimaryPackage(); pkg == nil || pkg.Name != "pdfcartridge-1.405.1007.deb" {
		t.Errorf("expected pdfcartridge-1.405.1007.deb, got %v", pkg)
	}
	want := "pdfcartridge 1.405.1007, not the newest: 1.406.0 is for fabric manifest 23, and this host has 21"
	if oldHost.Reason != want {
		t.Errorf("expected %q, got %q", want, oldHost.Reason)
	}

	newHost := cartridge.ResolveForHost("linux-x86_64", glibcOf("2.41"), 23)
	if newHost.Status != CompatStatusCompatible || newHost.ResolvedVersion != "1.406.0" {
		t.Fatalf("a host at 23 takes 1.406.0; got %v %q", newHost.Status, newHost.ResolvedVersion)
	}
	if m := newHost.ResolvedBuild.FabricManifestVersion; m == nil || *m != 23 {
		t.Errorf("the resolved build records manifest 23, got %v", m)
	}
}

// TEST7407: when the platform's builds are all for other fabric manifests, nothing is installed and the reason names the host's manifest and the ones there are, each once, in the order the versions list them; a platform with no build says so.
func Test7407_resolve_for_host_installs_nothing_built_for_another_manifest(t *testing.T) {
	cartridge := cartridgeWithVersions("pdfcartridge", []versionSpec{
		{version: "1.406.0", builds: []platformBuild{{"linux-x86_64", "deb", "pdfcartridge-1.406.0.deb", 23}}},
		{version: "1.405.1007", builds: []platformBuild{{"linux-x86_64", "deb", "pdfcartridge-1.405.1007.deb", 21}}},
		{version: "1.404.1005", builds: []platformBuild{{"linux-x86_64", "deb", "pdfcartridge-1.404.1005.deb", 21}}},
	})

	r := cartridge.ResolveForHost("linux-x86_64", glibcOf("2.41"), 22)
	if r.Status != CompatStatusIncompatible || r.ResolvedVersion != "" || r.ResolvedBuild != nil {
		t.Fatalf("a host at 22 installs nothing; got %v %q %v", r.Status, r.ResolvedVersion, r.ResolvedBuild)
	}
	want := "no version of pdfcartridge runs here: its builds for linux-x86_64 are for fabric manifest 23, 21, and this host has 22"
	if r.Reason != want {
		t.Errorf("expected %q, got %q", want, r.Reason)
	}

	none := cartridge.ResolveForHost("windows-x86_64", glibcOf("2.41"), 23)
	want = "no version of pdfcartridge has a build for windows-x86_64 that this host installs"
	if none.Status != CompatStatusIncompatible || none.Reason != want {
		t.Errorf("expected Incompatible %q, got %v %q", want, none.Status, none.Reason)
	}
}

// TEST7461: a host installs only a build its system has the glibc for. The newest version that needs a newer one is passed over for an older one that runs, naming both, what the newest needs and what the system has; when none runs, nothing is installed and the reason names the least any version needs; a system with the newest's glibc takes the newest.
func Test7461_resolve_for_host_installs_what_the_systems_glibc_runs(t *testing.T) {
	cartridge := cartridgeWithVersions("pdfcartridge", []versionSpec{
		{version: "1.409.1021", builds: []platformBuild{{"linux-x86_64", "deb", "pdfcartridge-1.409.1021.deb", 23}}},
		{version: "1.405.1007", builds: []platformBuild{{"linux-x86_64", "deb", "pdfcartridge-1.405.1007.deb", 23}}},
		{version: "1.404.1005", builds: []platformBuild{{"linux-x86_64", "deb", "pdfcartridge-1.404.1005.deb", 23}}},
	})
	for version, glibc := range map[string]string{"1.409.1021": "2.43", "1.405.1007": "2.35", "1.404.1005": "2.36"} {
		cartridge.Versions[version].Builds[0].Glibc = glibcOf(glibc)
	}

	newest := cartridge.ResolveForHost("linux-x86_64", glibcOf("2.43"), 23)
	if newest.Status != CompatStatusCompatible || newest.ResolvedVersion != "1.409.1021" || newest.Reason != "" || newest.Newest != nil {
		t.Errorf("a system with 2.43 takes the newest, passing over nothing; got %+v", newest)
	}

	// 2.35 runs a build that needs 2.35.
	for _, has := range []string{"2.41", "2.35"} {
		older := cartridge.ResolveForHost("linux-x86_64", glibcOf(has), 23)
		if older.Status != CompatStatusCompatibleOutdated || older.ResolvedVersion != "1.405.1007" {
			t.Fatalf("a system with %s takes 1.405.1007, outdated; got %v %q", has, older.Status, older.ResolvedVersion)
		}
		if pkg := older.ResolvedBuild.PrimaryPackage(); pkg == nil || pkg.Name != "pdfcartridge-1.405.1007.deb" {
			t.Errorf("expected pdfcartridge-1.405.1007.deb, got %v", pkg)
		}
		reason := "1.409.1021 needs glibc 2.43 or later, and this system has " + has
		if want := "pdfcartridge 1.405.1007, not the newest: " + reason; older.Reason != want {
			t.Errorf("expected %q, got %q", want, older.Reason)
		}
		if older.Newest == nil || *older.Newest != (PassedOver{Version: "1.409.1021", Reason: reason}) {
			t.Errorf("the newest is named with why, got %+v", older.Newest)
		}
	}

	// 2.9 is older than 2.35: releases are numbers, not text.
	for _, has := range []string{"2.31", "2.9"} {
		none := cartridge.ResolveForHost("linux-x86_64", glibcOf(has), 23)
		if none.Status != CompatStatusIncompatible || none.ResolvedVersion != "" || none.ResolvedBuild != nil || none.Newest != nil {
			t.Errorf("%s: nothing is installed; got %+v", has, none)
		}
		if want := "no version of pdfcartridge runs here: the least any needs is glibc 2.35, and this system has " + has; none.Reason != want {
			t.Errorf("expected %q, got %q", want, none.Reason)
		}
	}

	// Whether a build runs on a Linux system whose glibc is not known is never guessed.
	defer func() {
		if recover() == nil {
			t.Error("a Linux host with no glibc is refused")
		}
	}()
	cartridge.ResolveForHost("linux-x86_64", nil, 23)
}

// TEST7462: every Linux build declares the newest glibc it asks for, and no other build does: either is refused, naming the cartridge, the version, the build and its platform, and so is one that is no release.
func Test7462_a_linux_build_declares_its_glibc_and_no_other_does(t *testing.T) {
	refusal := func(platform, glibc string) string {
		data := versionWithBuild(t, `{"platform": "`+platform+`", "fabricManifestVersion": 23, `+glibc+`
			"packages": [{"name": "c", "url": "https://x/c", "sha256": "aa", "size": 1, "format": "deb"}]}`)
		if err := validateVersionData("pdfcartridge", "1.2.3", &data); err != nil {
			return err.Error()
		}
		return ""
	}
	for _, valid := range [][2]string{{"linux-x86_64", `"glibc": "2.34",`}, {"darwin-arm64", ""}} {
		if err := refusal(valid[0], valid[1]); err != "" {
			t.Errorf("%v is valid: %s", valid, err)
		}
	}
	for _, refused := range [][3]string{
		{"linux-x86_64", "", "Cartridge pdfcartridge v1.2.3: build[0] (linux-x86_64) declares no `glibc`"},
		{"windows-x86_64", `"glibc": "2.34",`, "Cartridge pdfcartridge v1.2.3: build[0] (windows-x86_64) declares `glibc` 2.34"},
		{"linux-x86_64", `"glibc": "2",`, "is not a glibc release"},
		{"linux-x86_64", `"glibc": "2.x",`, "is not a glibc release"},
		{"linux-x86_64", `"glibc": "",`, "is not a glibc release"},
		{"linux-x86_64", `"glibc": "2.34-1",`, "is not a glibc release"},
		{"linux-x86_64", `"glibc": "GLIBC_2.34",`, "is not a glibc release"},
	} {
		if err := refusal(refused[0], refused[1]); !strings.Contains(err, refused[2]) {
			t.Errorf("%s %s: expected %q, got %q", refused[0], refused[1], refused[2], err)
		}
	}
}

// TEST7408: a build that records no fabric manifest, or manifest 0, is refused, naming the cartridge, the version, the build and its platform.
func Test7408_a_build_without_a_fabric_manifest_is_refused(t *testing.T) {
	pkg := `"packages": [{"name": "c-1.2.3.deb", "url": "https://x/c-1.2.3.deb", "sha256": "aa", "size": 1, "format": "deb"}]`
	absent := versionWithBuild(t, `{"platform": "linux-x86_64", `+pkg+`}`)
	if absent.Builds[0].FabricManifestVersion != nil {
		t.Errorf("an absent fabricManifestVersion is read as absent, got %v", *absent.Builds[0].FabricManifestVersion)
	}
	err := validateVersionData("pdfcartridge", "1.2.3", &absent)
	want := NewParseError("Cartridge pdfcartridge v1.2.3: build[0] (linux-x86_64) declares no `fabricManifestVersion`").Error()
	if err == nil || err.Error() != want {
		t.Errorf("expected %q, got %v", want, err)
	}

	zero := versionWithBuild(t, `{"platform": "linux-x86_64", "fabricManifestVersion": 0, `+pkg+`}`)
	err = validateVersionData("pdfcartridge", "1.2.3", &zero)
	if err == nil || !strings.Contains(err.Error(), "build[0] (linux-x86_64) records fabric manifest 0") {
		t.Errorf("manifest 0 is refused, got %v", err)
	}

	recorded := versionWithBuild(t, `{"platform": "linux-x86_64", "fabricManifestVersion": 23, "glibc": "2.34", `+pkg+`}`)
	if m := recorded.Builds[0].FabricManifestVersion; m == nil || *m != 23 {
		t.Errorf("the recorded manifest is read, got %v", m)
	}
	if err := validateVersionData("pdfcartridge", "1.2.3", &recorded); err != nil {
		t.Errorf("a build recording manifest 23 is valid: %v", err)
	}
}

// TEST1853: host_platform() returns a normalized {os}-{arch} string with arch aarch64 mapped to arm64 — the exact form the registry uses.
func Test1853_host_platform_normalized_form(t *testing.T) {
	p := HostPlatform()
	idx := strings.Index(p, "-")
	if idx < 0 {
		t.Fatalf("host_platform must be os-arch, got %s", p)
	}
	os := p[:idx]
	arch := p[idx+1:]
	if os == "" {
		t.Errorf("os segment must be present: %s", os)
	}
	// The registry never uses the raw "aarch64"; it must be normalized.
	if arch == "aarch64" {
		t.Errorf("arch must be normalized to arm64, got '%s'", arch)
	}
}
