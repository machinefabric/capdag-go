package bifaci

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/machinefabric/capdag-go/cap"
	model "github.com/machinefabric/capdag-go/formal"
	"github.com/machinefabric/capdag-go/urn"
	lungo "github.com/machinefabric/lungo-go"
)

// CartridgeRepoError represents errors from cartridge repository operations
type CartridgeRepoError struct {
	Kind    string
	Message string
}

func (e *CartridgeRepoError) Error() string {
	return fmt.Sprintf("%s: %s", e.Kind, e.Message)
}

// NewHttpError creates an HTTP error
func NewHttpError(msg string) *CartridgeRepoError {
	return &CartridgeRepoError{Kind: "HttpError", Message: msg}
}

// NewParseError creates a parse error
func NewParseError(msg string) *CartridgeRepoError {
	return &CartridgeRepoError{Kind: "ParseError", Message: msg}
}

// NewStatusError: url — the charter's or the manifest's — answered with a
// status that is not a success. The message names that URL, so it says what
// is missing or broken, not only which registry it belongs to.
func NewStatusError(url string, status int) *CartridgeRepoError {
	return &CartridgeRepoError{Kind: "StatusError", Message: fmt.Sprintf("%s answered HTTP %d", url, status)}
}

// NewNetworkBlockedError creates a network blocked error
func NewNetworkBlockedError(msg string) *CartridgeRepoError {
	return &CartridgeRepoError{Kind: "NetworkBlocked", Message: msg}
}

// NewUncharteredError: nothing is at <anchor>/charter.json — the URL is not a
// registry MachineFabric chartered, and nothing it serves is used.
func NewUncharteredError(msg string) *CartridgeRepoError {
	return &CartridgeRepoError{Kind: "Unchartered", Message: msg}
}

// NewCharterRefusedError: the registry's charter is there and is not this
// registry's.
func NewCharterRefusedError(msg string) *CartridgeRepoError {
	return &CartridgeRepoError{Kind: "CharterRefused", Message: msg}
}

// charterFetchError is the repo error a failed charter fetch is.
func charterFetchError(err error) *CartridgeRepoError {
	var fetchErr *CharterFetchError
	if !errors.As(err, &fetchErr) {
		return NewHttpError(err.Error())
	}
	switch fetchErr.Kind {
	case CharterFetchUnchartered:
		return NewUncharteredError(err.Error())
	case CharterFetchRefused:
		return NewCharterRefusedError(err.Error())
	case CharterFetchHTTP:
		return NewStatusError(fetchErr.URL, fetchErr.Status)
	default:
		return NewHttpError(err.Error())
	}
}

// CartridgeRegistrySchemaVersion is the schema revision of the cartridge
// registry this build reads (schemas/cartridge-registry/v10.json): its cap
// groups carry each cartridge's cap definitions exactly as its manifest
// declares them, including the dims each was built from.
const CartridgeRegistrySchemaVersion = "10.0"

// CartridgeDistributionInfo represents package distribution data.
// `Url` is the absolute URL of the package — every consumer downloads
// from that URL directly. There is no derived URL pattern any more.
type CartridgeDistributionInfo struct {
	Name   string `json:"name"`
	Sha256 string `json:"sha256"`
	Size   uint64 `json:"size"`
	Url    string `json:"url"`
	// Format is the installer format: "pkg" (macOS), "deb"/"rpm" (Linux),
	// "msi"/"exe" (Windows). nil when the manifest does not declare it;
	// validation refuses that, and an empty one, naming the build and the
	// package.
	Format *string `json:"format,omitempty"`
}

// CartridgeBuild represents a platform-specific build within a version.
//
// A platform may ship more than one installer format (e.g. linux-x86_64
// → `.deb` + `.rpm`), so `Packages` is a list; consumers pick the format
// the host can run via PrimaryPackage.
type CartridgeBuild struct {
	Platform string `json:"platform"`
	// The fabric manifest version this build was built against. A host
	// admits a cartridge only at its own fabric manifest version, so it
	// installs only a build recorded at that version (ResolveForHost). nil
	// when the manifest does not declare it; validation refuses that, and 0,
	// naming the build.
	FabricManifestVersion *uint32 `json:"fabricManifestVersion,omitempty"`
	// The newest glibc a Linux build asks for, measured when it was
	// published. A host whose system has an older one cannot start the build,
	// so it does not install it (ResolveForHost). Every Linux build declares
	// one and no other does; validation refuses either, naming the build.
	Glibc *string `json:"glibc,omitempty"`
	// Per-format installer list (`.pkg`/`.deb`/`.rpm`/`.msi`/`.exe`): what
	// installs the build, and the only field read for it. nil when the
	// manifest does not declare it; validation refuses that by name, and an
	// empty list too. The singular `package` a registry writes beside it for
	// installed macOS apps is read by no one.
	Packages *[]CartridgeDistributionInfo `json:"packages,omitempty"`
}

// PrimaryPackage returns the installer package the host should use,
// preferring the platform's native format, from `Packages` alone. nil when
// the build declares no packages or an empty list, which a validated
// manifest never holds.
func (b *CartridgeBuild) PrimaryPackage() *CartridgeDistributionInfo {
	if b.Packages == nil {
		return nil
	}
	packages := *b.Packages
	os := b.Platform
	if i := strings.Index(os, "-"); i >= 0 {
		os = os[:i]
	}
	var preference []string
	switch os {
	case "darwin":
		preference = []string{"pkg"}
	case "linux":
		preference = []string{"deb", "rpm"}
	case "windows":
		preference = []string{"msi", "exe"}
	}
	for _, format := range preference {
		for i := range packages {
			if packages[i].Format != nil && *packages[i].Format == format {
				return &packages[i]
			}
		}
	}
	if len(packages) > 0 {
		return &packages[0]
	}
	return nil
}

// CartridgeVersionData represents a cartridge version's data (v5.0 schema).
// Each version has one or more platform-specific builds.
//
// `NotesUrl` is the absolute URL of the version's release-notes
// Markdown file, when one was uploaded at publish time. Optional —
// cartridges historically did not ship per-version notes.
type CartridgeVersionData struct {
	ReleaseDate   string           `json:"releaseDate"`
	Changelog     []string         `json:"changelog,omitempty"`
	MinAppVersion string           `json:"minAppVersion,omitempty"`
	Builds        []CartridgeBuild `json:"builds"`
	NotesUrl      string           `json:"notesUrl,omitempty"`
}

// CartridgeRegistryEntry represents a cartridge entry in the v4.0
// registry (nested format). Each entry's capability surface lives in
// CapGroups; there is no flat caps list.
type CartridgeRegistryEntry struct {
	Name          string                          `json:"name"`
	Description   string                          `json:"description"`
	Author        string                          `json:"author"`
	PageUrl       string                          `json:"pageUrl,omitempty"`
	TeamId        string                          `json:"teamId"`
	MinAppVersion string                          `json:"minAppVersion,omitempty"`
	CapGroups     []CapGroup                      `json:"cap_groups,omitempty"`
	Categories    []string                        `json:"categories,omitempty"`
	Tags          []string                        `json:"tags,omitempty"`
	LatestVersion string                          `json:"latestVersion"`
	Versions      map[string]CartridgeVersionData `json:"versions"`
}

// CartridgeChannel is the distribution channel for a cartridge entry.
// Mirrors capdag's CartridgeChannel and the registry's
// channels.<channel> keys.
type CartridgeChannel string

const (
	// User-facing builds. Promoted via the publish script's --release.
	CartridgeChannelRelease CartridgeChannel = "release"
	// In-flight builds. Default for the publish scripts.
	CartridgeChannelNightly CartridgeChannel = "nightly"
)

// ParseCartridgeChannel parses the wire-form string ("release" /
// "nightly") at runtime. Anything else is a hard error so a typo never
// silently masquerades as a known channel. Mirrors Rust's
// CartridgeChannel::parse (capdag/src/bifaci/cartridge_repo.rs).
func ParseCartridgeChannel(s string) (CartridgeChannel, error) {
	switch s {
	case "release":
		return CartridgeChannelRelease, nil
	case "nightly":
		return CartridgeChannelNightly, nil
	default:
		return "", fmt.Errorf("invalid CartridgeChannel '%s'; expected 'release' or 'nightly'", s)
	}
}

// UnmarshalJSON deserializes a CartridgeChannel from its lowercase wire
// form, rejecting any value that is not "release" or "nightly". Mirrors
// the Rust enum's `#[serde(rename_all = "lowercase")]` Deserialize, which
// fails on unknown variants — there are no defaults and no tolerated
// aliases.
func (c *CartridgeChannel) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	parsed, err := ParseCartridgeChannel(s)
	if err != nil {
		return err
	}
	*c = parsed
	return nil
}

// CartridgeChannelEntries is one channel's cartridges map. Always
// present in the parent registry, possibly empty.
type CartridgeChannelEntries struct {
	Cartridges map[string]CartridgeRegistryEntry `json:"cartridges"`
}

// CartridgeRegistryChannels is the per-channel partitioning of the
// registry. Each channel is a distinct namespace — a cartridge id can
// exist independently in release and nightly with different versions
// and metadata.
type CartridgeRegistryChannels struct {
	Release CartridgeChannelEntries `json:"release"`
	Nightly CartridgeChannelEntries `json:"nightly"`
}

// CartridgeRegistry represents the channel-partitioned cartridge registry.
// Both `release` and `nightly` are always present (possibly empty) so
// consumers never need conditional fallbacks.
type CartridgeRegistry struct {
	SchemaVersion   string `json:"schemaVersion"`
	RegistryVersion uint32 `json:"registryVersion"`
	LastUpdated     string `json:"lastUpdated"`
	// RegistryURL is the registry's anchor — the URL its charter is served
	// under, and the registry_url every cartridge from it records.
	RegistryURL       string                    `json:"registryUrl"`
	FabricRegistryURL string                    `json:"fabricRegistryUrl"`
	Channels          CartridgeRegistryChannels `json:"channels"`
}

// CartridgeRegistryVersion is the cartridge registry regime version this
// implementation speaks: the {registry_version} its charter's manifest
// location is filled with. It rejects any manifest whose registryVersion
// differs.
const CartridgeRegistryVersion uint32 = 6

// CartridgeInfo represents a cartridge in the flat API response format.
//
// The cartridge's capability surface lives in CapGroups; there is no
// flat caps list. The Homepage field has been removed (it was never on
// the wire). IterCaps walks every cap across every group in declaration
// order.
type CartridgeInfo struct {
	Id                string                          `json:"id"`
	Name              string                          `json:"name"`
	Version           string                          `json:"version"`
	Description       string                          `json:"description"`
	Author            string                          `json:"author"`
	TeamId            string                          `json:"teamId"`
	SignedAt          string                          `json:"signedAt"`
	MinAppVersion     string                          `json:"minAppVersion,omitempty"`
	PageUrl           string                          `json:"pageUrl,omitempty"`
	Categories        []string                        `json:"categories,omitempty"`
	Tags              []string                        `json:"tags,omitempty"`
	CapGroups         []CapGroup                      `json:"cap_groups"`
	Versions          map[string]CartridgeVersionData `json:"versions"`
	AvailableVersions []string                        `json:"availableVersions,omitempty"`
	// Channel this entry belongs to. Set by the transformer; consumers
	// must not synthesize this field — it comes from the registry's
	// `channels` partitioning.
	Channel CartridgeChannel `json:"channel"`
	// RegistryUrl is the registry URL this entry was fetched from.
	// Stamped onto each entry by the fetch path based on the URL the
	// manifest was served from. Verbatim string — never trimmed,
	// normalized, or re-derived from the manifest body. Identity
	// comparison is byte equality.
	RegistryUrl string `json:"registryUrl"`
}

// UnmarshalJSON deserializes a CartridgeInfo from the wire shape. The
// camelCase string fields version/description/author/team_id/signed_at/
// min_app_version/page_url tolerate an explicit JSON null by coercing it
// to the empty string — this is the only tolerated coercion (mirrors
// Rust's null_as_empty_string deserializer); every other malformed input
// is a hard error.
func (c *CartridgeInfo) UnmarshalJSON(data []byte) error {
	type rawInfo struct {
		Id                string                          `json:"id"`
		Name              string                          `json:"name"`
		Version           *string                         `json:"version"`
		Description       *string                         `json:"description"`
		Author            *string                         `json:"author"`
		TeamId            *string                         `json:"teamId"`
		SignedAt          *string                         `json:"signedAt"`
		MinAppVersion     *string                         `json:"minAppVersion"`
		PageUrl           *string                         `json:"pageUrl"`
		Categories        []string                        `json:"categories"`
		Tags              []string                        `json:"tags"`
		CapGroups         []CapGroup                      `json:"cap_groups"`
		Versions          map[string]CartridgeVersionData `json:"versions"`
		AvailableVersions []string                        `json:"availableVersions"`
		Channel           CartridgeChannel                `json:"channel"`
		RegistryUrl       string                          `json:"registryUrl"`
	}
	var raw rawInfo
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	deref := func(p *string) string {
		if p == nil {
			return ""
		}
		return *p
	}
	c.Id = raw.Id
	c.Name = raw.Name
	c.Version = deref(raw.Version)
	c.Description = deref(raw.Description)
	c.Author = deref(raw.Author)
	c.TeamId = deref(raw.TeamId)
	c.SignedAt = deref(raw.SignedAt)
	c.MinAppVersion = deref(raw.MinAppVersion)
	c.PageUrl = deref(raw.PageUrl)
	c.Categories = raw.Categories
	c.Tags = raw.Tags
	c.CapGroups = raw.CapGroups
	c.Versions = raw.Versions
	c.AvailableVersions = raw.AvailableVersions
	c.Channel = raw.Channel
	c.RegistryUrl = raw.RegistryUrl
	return nil
}

// IterCaps yields every cap across every cap group in declaration order.
// Use this whenever you need a flat view of the cartridge's caps now
// that the on-wire shape groups them.
func (p *CartridgeInfo) IterCaps() []cap.Cap {
	var out []cap.Cap
	for _, g := range p.CapGroups {
		out = append(out, g.Caps...)
	}
	return out
}

// IsSigned checks if cartridge is signed (has team_id and signed_at)
func (p *CartridgeInfo) IsSigned() bool {
	return p.TeamId != "" && p.SignedAt != ""
}

// CompatStatus is the host-compatibility status of a registry cartridge,
// resolved against a host's platform and the fabric manifest version it is
// built against. Mirrors the proto CartridgeCompatibilityStatus.
type CompatStatus int

const (
	// CompatStatusCompatible: the latest version has an installable build
	// for this host's platform and fabric manifest — install it.
	CompatStatusCompatible CompatStatus = iota
	// CompatStatusCompatibleOutdated: the latest version has no such build,
	// but an older version does; ResolvedVersion names that older version.
	// Install it, mark outdated.
	CompatStatusCompatibleOutdated
	// CompatStatusIncompatible: no version has such a build. Nothing to
	// install; the reason says whether the platform has no build at all or
	// only builds for other fabric manifests, naming them.
	CompatStatusIncompatible
)

// CartridgeCompatibilityResolution is the resolved verdict a host attaches
// to an available cartridge: which version and build it installs (if any)
// and a human reason when it is not the latest.
type CartridgeCompatibilityResolution struct {
	Status       CompatStatus
	HostPlatform string
	// HostFabricManifestVersion is the fabric manifest version the host is
	// built against, which the resolved build records.
	HostFabricManifestVersion uint32
	// ResolvedVersion is the newest version that has an installable build
	// for this host (empty when Incompatible).
	ResolvedVersion string
	// ResolvedBuild is that version's build for this host (nil when
	// Incompatible). Copied from the registry data; its PrimaryPackage is
	// what the host installs.
	ResolvedBuild *CartridgeBuild
	// Reason is what is said of it, set whenever Status is not Compatible: the
	// version installed and why it is not the newest, or why nothing is
	// installed.
	Reason string
	// Newest is the cartridge's newest version, when it is not the one
	// resolved, and why: set exactly when an older one is (CompatibleOutdated).
	// A host that installs the older one says so.
	Newest *PassedOver
}

// PassedOver is the newest version a registry lists of a cartridge, passed over
// for an older one. Reason is what its nearest build lacks, naming the version.
type PassedOver struct {
	Version string
	Reason  string
}

// parseGlibc reads the glibc release text names ("2.35", or "2.2.5" for the
// three-part names of its early versions), as the install model takes it.
func parseGlibc(text string) (model.Glibc, error) {
	parts := strings.Split(text, ".")
	numbers := [3]*big.Int{nat(0), nat(0), nat(0)}
	valid := len(parts) == 2 || len(parts) == 3
	for i := 0; valid && i < len(parts); i++ {
		n, err := strconv.ParseUint(parts[i], 10, 32)
		valid = err == nil
		numbers[i] = nat(n)
	}
	if !valid {
		return model.Glibc{}, fmt.Errorf("'%s' is not a glibc release, which is two or three numbers, as 2.35", text)
	}
	return model.Glibc{Major: numbers[0], Minor: numbers[1], Patch: numbers[2]}, nil
}

// modelGlibc is a glibc a validated manifest or the host declares, nil for
// none, as the install model takes it.
func modelGlibc(text *string) lungo.Option[model.Glibc] {
	if text == nil {
		return lungo.None[model.Glibc]()
	}
	return lungo.Some(decided(parseGlibc(*text)))
}

func glibcName(glibc model.Glibc) string {
	name := fmt.Sprintf("%s.%s", glibc.Major, glibc.Minor)
	if glibc.Patch.Sign() != 0 {
		name += "." + glibc.Patch.String()
	}
	return name
}

// HostPlatform returns the platform string ({os}-{arch}) of the binary
// that calls this, in the exact form the registry uses
// (`darwin-arm64`, `darwin-x86_64`, `linux-x86_64`, `windows-x86_64`).
// Derived from runtime.GOOS/runtime.GOARCH — the engine binary literally
// runs on this platform, so this is the authoritative host string for
// compatibility resolution. Single source of truth: every consumer that
// needs "what am I running on?" calls this rather than re-deriving the
// os/arch mapping.
func HostPlatform() string {
	var os string
	switch runtime.GOOS {
	case "darwin":
		os = "darwin"
	case "linux":
		os = "linux"
	case "windows":
		os = "windows"
	default:
		os = runtime.GOOS
	}
	arch := runtime.GOARCH
	switch arch {
	case "arm64":
		arch = "arm64"
	case "amd64":
		// Go reports x86-64 as "amd64"; the registry uses "x86_64".
		arch = "x86_64"
	case "aarch64":
		arch = "arm64"
	}
	return fmt.Sprintf("%s-%s", os, arch)
}

// installable reports whether a build is one a host on hostPlatform, whose
// system has the glibc hostGlibc, installs at fabric manifest hostManifest:
// for the platform, recorded at the host's manifest, with an installer
// package, that the system runs.
func (b *CartridgeBuild) installable(hostPlatform string, hostGlibc *string, hostManifest uint32) bool {
	return b.Platform == hostPlatform && b.FabricManifestVersion != nil &&
		*b.FabricManifestVersion == hostManifest && b.PrimaryPackage() != nil &&
		decided(model.Runs(modelGlibc(b.Glibc), modelGlibc(hostGlibc)))
}

// buildForHost finds the build of a version a host on hostPlatform at
// fabric manifest hostManifest installs, if that version holds one.
func (p *CartridgeInfo) buildForHost(version, hostPlatform string, hostGlibc *string, hostManifest uint32) *CartridgeBuild {
	vd, ok := p.Versions[version]
	if !ok {
		return nil
	}
	for i := range vd.Builds {
		if vd.Builds[i].installable(hostPlatform, hostGlibc, hostManifest) {
			return &vd.Builds[i]
		}
	}
	return nil
}

// ResolveForHost resolves which version and build a host installs: of the
// versions, newest first (AvailableVersions is the authoritative
// newest-first ordering), the newest holding a build for hostPlatform,
// recorded at the host's own fabric manifest version, that carries an
// installer package and asks for no newer glibc than the system has
// (hostGlibc, "2.36"; nil for a system that is not Linux). A host admits a cartridge only
// at its own fabric manifest version, and its system starts only what it has
// the glibc for, so it never installs a build it would refuse or could not
// start. The decision is the proved model's (CapDAG.Registry.Install.resolve):
//   - the version found IS the latest → Compatible
//   - it is older than the latest → CompatibleOutdated, naming the latest and
//     what its nearest build lacks
//   - none holds one → Incompatible, by what the nearest build of all lacks: the
//     platform has none this host installs from, or only for other manifests,
//     naming them, or each needs a newer glibc, naming the least
//
// "Latest" is the first of AvailableVersions. A build that records no
// fabric manifest is read as built for 0, a version no host is built
// against: validation refuses such a build in a manifest, so it reaches no
// host.
func (p *CartridgeInfo) ResolveForHost(hostPlatform string, hostGlibc *string, hostFabricManifestVersion uint32) CartridgeCompatibilityResolution {
	if strings.HasPrefix(hostPlatform, "linux-") && hostGlibc == nil {
		panic("BUG: a Linux host names its glibc: whether a build runs on it is never guessed")
	}
	listed := make([]model.Listed, 0, len(p.AvailableVersions))
	for _, ver := range p.AvailableVersions {
		vd, ok := p.Versions[ver]
		if !ok {
			continue
		}
		builds := make([]model.Build, 0, len(vd.Builds))
		for i := range vd.Builds {
			b := &vd.Builds[i]
			var manifest uint64
			if b.FabricManifestVersion != nil {
				manifest = uint64(*b.FabricManifestVersion)
			}
			builds = append(builds, model.Build{
				Platform:    b.Platform,
				Manifest:    nat(manifest),
				Installable: b.PrimaryPackage() != nil,
				Needs:       modelGlibc(b.Glibc),
			})
		}
		listed = append(listed, model.Listed{Version: ver, Builds: builds})
	}
	choice := decided(model.Resolve(listed, hostPlatform, nat(uint64(hostFabricManifestVersion)), modelGlibc(hostGlibc)))
	manifests := func(of []*big.Int) string {
		names := make([]string, len(of))
		for i, m := range of {
			names[i] = m.String()
		}
		return strings.Join(names, ", ")
	}
	resolved := func(status CompatStatus, version string, newest *PassedOver) CartridgeCompatibilityResolution {
		build := p.buildForHost(version, hostPlatform, hostGlibc, hostFabricManifestVersion)
		if build == nil {
			panic(fmt.Sprintf("BUG: the install model chose %s v%s, which holds no installable %s build for fabric manifest %d",
				p.Id, version, hostPlatform, hostFabricManifestVersion))
		}
		copied := *build
		reason := ""
		if newest != nil {
			reason = fmt.Sprintf("%s %s, not the newest: %s", p.Id, version, newest.Reason)
		}
		return CartridgeCompatibilityResolution{
			Status:                    status,
			HostPlatform:              hostPlatform,
			HostFabricManifestVersion: hostFabricManifestVersion,
			ResolvedVersion:           version,
			ResolvedBuild:             &copied,
			Reason:                    reason,
			Newest:                    newest,
		}
	}
	switch c := choice.(type) {
	case model.ChoiceCurrent:
		return resolved(CompatStatusCompatible, c.Version, nil)
	case model.ChoiceOutdated:
		var reason string
		switch why := c.Why.(type) {
		case model.MissNoBuild:
			reason = fmt.Sprintf("%s has no build for %s that this host installs", c.Newest, hostPlatform)
		case model.MissOtherManifests:
			reason = fmt.Sprintf("%s is for fabric manifest %s, and this host has %d",
				c.Newest, manifests(why.Manifests), hostFabricManifestVersion)
		case model.MissNeedsGlibc:
			reason = fmt.Sprintf("%s needs glibc %s or later, and this system has %s", c.Newest, glibcName(why.Least), *hostGlibc)
		default:
			panic("BUG: the model's Miss has three constructors")
		}
		return resolved(CompatStatusCompatibleOutdated, c.Version, &PassedOver{Version: c.Newest, Reason: reason})
	case model.ChoiceNothing:
		var reason string
		switch why := c.Why.(type) {
		case model.MissNoBuild:
			reason = fmt.Sprintf("no version of %s has a build for %s that this host installs", p.Id, hostPlatform)
		case model.MissOtherManifests:
			reason = fmt.Sprintf("no version of %s runs here: its builds for %s are for fabric manifest %s, and this host has %d",
				p.Id, hostPlatform, manifests(why.Manifests), hostFabricManifestVersion)
		case model.MissNeedsGlibc:
			reason = fmt.Sprintf("no version of %s runs here: the least any needs is glibc %s, and this system has %s",
				p.Id, glibcName(why.Least), *hostGlibc)
		default:
			panic("BUG: the model's Miss has three constructors")
		}
		return CartridgeCompatibilityResolution{
			Status:                    CompatStatusIncompatible,
			HostPlatform:              hostPlatform,
			HostFabricManifestVersion: hostFabricManifestVersion,
			Reason:                    reason,
		}
	default:
		panic("BUG: the model's Choice has three constructors")
	}
}

// CartridgeRegistryResponse represents the cartridge registry response (flat format)
type CartridgeRegistryResponse struct {
	Cartridges []CartridgeInfo `json:"cartridges"`
}

// CartridgeSuggestion represents a cartridge suggestion for a missing cap.
// Channel propagates from the source registry — the UI uses it to render
// the release/nightly distinction without re-deriving.
type CartridgeSuggestion struct {
	CartridgeId          string           `json:"cartridgeId"`
	CartridgeName        string           `json:"cartridgeName"`
	CartridgeDescription string           `json:"cartridgeDescription"`
	CapUrn               string           `json:"capUrn"`
	CapTitle             string           `json:"capTitle"`
	LatestVersion        string           `json:"latestVersion"`
	RepoUrl              string           `json:"repoUrl"`
	PageUrl              string           `json:"pageUrl"`
	Channel              CartridgeChannel `json:"channel"`
}

// CartridgeRepoServer serves registry data with queries.
// Transforms v4.0 nested registry schema to flat API response format.
type CartridgeRepoServer struct {
	registry CartridgeRegistry
}

// NewCartridgeRepoServer creates a new server instance from a
// channel-partitioned registry of the schema this build reads.
func NewCartridgeRepoServer(registry CartridgeRegistry) (*CartridgeRepoServer, error) {
	if registry.SchemaVersion != CartridgeRegistrySchemaVersion {
		return nil, NewParseError(fmt.Sprintf(
			"Unsupported registry schema version: %s. Required: %s",
			registry.SchemaVersion, CartridgeRegistrySchemaVersion,
		))
	}
	if registry.RegistryVersion != CartridgeRegistryVersion {
		return nil, NewParseError(fmt.Sprintf(
			"Unsupported cartridge registry version: %d. This build speaks v%d.",
			registry.RegistryVersion, CartridgeRegistryVersion,
		))
	}
	// A cartridge registry must declare the fabric its caps resolve against. The
	// consuming client cross-checks this equals its own fabric (so all registries
	// share one fabric); here we require it is at least present.
	if registry.RegistryURL == "" {
		return nil, NewParseError("Cartridge registry manifest is missing registryUrl (the registry's anchor)")
	}
	if registry.FabricRegistryURL == "" {
		return nil, NewParseError("Cartridge registry manifest is missing fabricRegistryUrl (the fabric its caps resolve against)")
	}
	if registry.Channels.Release.Cartridges == nil {
		registry.Channels.Release.Cartridges = map[string]CartridgeRegistryEntry{}
	}
	if registry.Channels.Nightly.Cartridges == nil {
		registry.Channels.Nightly.Cartridges = map[string]CartridgeRegistryEntry{}
	}
	// A registry is bytes another program wrote: every definition in it is
	// held to the definition rules before anything routes by it, as a
	// cartridge's own manifest is.
	for _, channel := range []struct {
		name    string
		entries map[string]CartridgeRegistryEntry
	}{
		{"release", registry.Channels.Release.Cartridges},
		{"nightly", registry.Channels.Nightly.Cartridges},
	} {
		ids := make([]string, 0, len(channel.entries))
		for id := range channel.entries {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			for _, group := range channel.entries[id].CapGroups {
				for i := range group.Caps {
					if err := cap.ValidateCapDefinition(&group.Caps[i]); err != nil {
						return nil, NewParseError(fmt.Sprintf("cartridge %s (%s): %v", id, channel.name, err))
					}
				}
			}
		}
	}
	return &CartridgeRepoServer{registry: registry}, nil
}

// validateVersionData validates that version data has all required fields
func validateVersionData(id, version string, versionData *CartridgeVersionData) error {
	if len(versionData.Builds) == 0 {
		return NewParseError(fmt.Sprintf("Cartridge %s v%s: no builds", id, version))
	}
	for i, build := range versionData.Builds {
		if build.Platform == "" {
			return NewParseError(fmt.Sprintf(
				"Cartridge %s v%s: build[%d] missing platform", id, version, i,
			))
		}
		if build.FabricManifestVersion == nil {
			return NewParseError(fmt.Sprintf(
				"Cartridge %s v%s: build[%d] (%s) declares no `fabricManifestVersion`", id, version, i, build.Platform,
			))
		}
		if *build.FabricManifestVersion == 0 {
			return NewParseError(fmt.Sprintf(
				"Cartridge %s v%s: build[%d] (%s) records fabric manifest 0, which names no manifest; a build is built against manifest 1 or later",
				id, version, i, build.Platform,
			))
		}
		if linux := strings.HasPrefix(build.Platform, "linux-"); linux && build.Glibc == nil {
			return NewParseError(fmt.Sprintf(
				"Cartridge %s v%s: build[%d] (%s) declares no `glibc`: a Linux build says the newest one it asks for",
				id, version, i, build.Platform,
			))
		} else if !linux && build.Glibc != nil {
			return NewParseError(fmt.Sprintf(
				"Cartridge %s v%s: build[%d] (%s) declares `glibc` %s, which only a Linux build asks for",
				id, version, i, build.Platform, *build.Glibc,
			))
		} else if linux {
			if _, err := parseGlibc(*build.Glibc); err != nil {
				return NewParseError(fmt.Sprintf(
					"Cartridge %s v%s: build[%d] (%s) declares `glibc` %v", id, version, i, build.Platform, err,
				))
			}
		}
		if build.Packages == nil {
			return NewParseError(fmt.Sprintf(
				"Cartridge %s v%s: build[%d] (%s) declares no `packages`", id, version, i, build.Platform,
			))
		}
		if len(*build.Packages) == 0 {
			return NewParseError(fmt.Sprintf(
				"Cartridge %s v%s: build[%d] (%s) ships no packages", id, version, i, build.Platform,
			))
		}
		for j, pkg := range *build.Packages {
			if pkg.Name == "" {
				return NewParseError(fmt.Sprintf(
					"Cartridge %s v%s: build[%d] (%s) package[%d] missing name",
					id, version, i, build.Platform, j,
				))
			}
			if pkg.Format == nil {
				return NewParseError(fmt.Sprintf(
					"Cartridge %s v%s: build[%d] (%s) package[%d] declares no `format`",
					id, version, i, build.Platform, j,
				))
			}
			if *pkg.Format == "" {
				return NewParseError(fmt.Sprintf(
					"Cartridge %s v%s: build[%d] (%s) package[%d] (%s) missing format",
					id, version, i, build.Platform, j, pkg.Name,
				))
			}
		}
	}
	return nil
}

// compareVersions orders two cartridge version strings by their dotted
// numeric parts, returning -1, 0, or 1; a missing part counts as 0 and a part
// that is not a number is skipped. The one order cartridge versions have: the
// registry's latest, and the installed version a host attaches
// (NewestVersionDir).
func compareVersions(a, b string) int {
	partsA := parseVersion(a)
	partsB := parseVersion(b)

	maxLen := len(partsA)
	if len(partsB) > maxLen {
		maxLen = len(partsB)
	}

	for i := 0; i < maxLen; i++ {
		var numA, numB uint32
		if i < len(partsA) {
			numA = partsA[i]
		}
		if i < len(partsB) {
			numB = partsB[i]
		}
		if numA < numB {
			return -1
		} else if numA > numB {
			return 1
		}
	}

	return 0
}

// parseVersion parses a version string into numeric parts
func parseVersion(v string) []uint32 {
	parts := strings.Split(v, ".")
	nums := make([]uint32, 0, len(parts))
	for _, p := range parts {
		if num, err := strconv.ParseUint(p, 10, 32); err == nil {
			nums = append(nums, uint32(num))
		}
	}
	return nums
}

// entryToCartridgeInfo flattens one channel-entry into a CartridgeInfo.
// Fails hard if the entry's LatestVersion is missing from Versions or
// if the latest version's builds are malformed.
func (s *CartridgeRepoServer) entryToCartridgeInfo(
	channel CartridgeChannel,
	id string,
	entry CartridgeRegistryEntry,
) (CartridgeInfo, error) {
	latestVersion := entry.LatestVersion
	versionData, ok := entry.Versions[latestVersion]
	if !ok {
		return CartridgeInfo{}, NewParseError(fmt.Sprintf(
			"Cartridge %s (%s): latestVersion %s not found in versions",
			id, channel, latestVersion,
		))
	}
	if err := validateVersionData(id, latestVersion, &versionData); err != nil {
		return CartridgeInfo{}, err
	}

	availableVersions := make([]string, 0, len(entry.Versions))
	for version := range entry.Versions {
		availableVersions = append(availableVersions, version)
	}
	sort.Slice(availableVersions, func(i, j int) bool {
		return compareVersions(availableVersions[i], availableVersions[j]) > 0
	})

	minAppVersion := versionData.MinAppVersion
	if minAppVersion == "" {
		minAppVersion = entry.MinAppVersion
	}
	capGroups := entry.CapGroups
	if capGroups == nil {
		capGroups = []CapGroup{}
	}
	categories := entry.Categories
	if categories == nil {
		categories = []string{}
	}
	tags := entry.Tags
	if tags == nil {
		tags = []string{}
	}

	return CartridgeInfo{
		Id:                id,
		Name:              entry.Name,
		Version:           latestVersion,
		Description:       entry.Description,
		Author:            entry.Author,
		TeamId:            entry.TeamId,
		SignedAt:          versionData.ReleaseDate,
		MinAppVersion:     minAppVersion,
		PageUrl:           entry.PageUrl,
		Categories:        categories,
		Tags:              tags,
		CapGroups:         capGroups,
		Versions:          entry.Versions,
		AvailableVersions: availableVersions,
		Channel:           channel,
	}, nil
}

// TransformToCartridgeArray walks both channels and emits CartridgeInfo
// for every entry, preserving channel provenance. Release entries
// appear before nightly entries in the result.
func (s *CartridgeRepoServer) TransformToCartridgeArray() ([]CartridgeInfo, error) {
	result := make([]CartridgeInfo, 0,
		len(s.registry.Channels.Release.Cartridges)+len(s.registry.Channels.Nightly.Cartridges))

	for _, ch := range []CartridgeChannel{CartridgeChannelRelease, CartridgeChannelNightly} {
		entries := s.channelEntries(ch)
		for id, entry := range entries {
			info, err := s.entryToCartridgeInfo(ch, id, entry)
			if err != nil {
				return nil, err
			}
			result = append(result, info)
		}
	}
	return result, nil
}

// channelEntries returns the cartridges map for the requested channel.
func (s *CartridgeRepoServer) channelEntries(ch CartridgeChannel) map[string]CartridgeRegistryEntry {
	switch ch {
	case CartridgeChannelRelease:
		return s.registry.Channels.Release.Cartridges
	case CartridgeChannelNightly:
		return s.registry.Channels.Nightly.Cartridges
	default:
		return nil
	}
}

// GetCartridges returns all cartridges (API response format)
func (s *CartridgeRepoServer) GetCartridges() (*CartridgeRegistryResponse, error) {
	cartridges, err := s.TransformToCartridgeArray()
	if err != nil {
		return nil, err
	}
	return &CartridgeRegistryResponse{Cartridges: cartridges}, nil
}

// GetCartridgeById returns a cartridge by (channel, id). Channel is
// required because the same id can independently exist in both
// channels with different versions/metadata.
func (s *CartridgeRepoServer) GetCartridgeById(channel CartridgeChannel, id string) (*CartridgeInfo, error) {
	if channel != CartridgeChannelRelease && channel != CartridgeChannelNightly {
		return nil, NewParseError(fmt.Sprintf("Invalid channel %q", channel))
	}
	entries := s.channelEntries(channel)
	entry, ok := entries[id]
	if !ok {
		return nil, nil
	}
	info, err := s.entryToCartridgeInfo(channel, id, entry)
	if err != nil {
		return nil, err
	}
	return &info, nil
}

// SearchCartridges searches cartridges by free-text query.
//
// Matches against cartridge name, description, tags, and cap titles. Cap
// URN strings are NOT substring-matched: a cap URN is a tagged
// identifier and substring matching against it is a category error. Use
// GetCartridgesByCap to look up cartridges that provide a specific cap.
func (s *CartridgeRepoServer) SearchCartridges(query string) ([]CartridgeInfo, error) {
	all, err := s.TransformToCartridgeArray()
	if err != nil {
		return nil, err
	}

	lowerQuery := strings.ToLower(query)
	results := make([]CartridgeInfo, 0)

	for _, c := range all {
		if strings.Contains(strings.ToLower(c.Name), lowerQuery) ||
			strings.Contains(strings.ToLower(c.Description), lowerQuery) {
			results = append(results, c)
			continue
		}
		found := false
		for _, tag := range c.Tags {
			if strings.Contains(strings.ToLower(tag), lowerQuery) {
				found = true
				break
			}
		}
		if found {
			results = append(results, c)
			continue
		}
		for _, cap := range c.IterCaps() {
			if strings.Contains(strings.ToLower(cap.Title), lowerQuery) {
				found = true
				break
			}
		}
		if found {
			results = append(results, c)
		}
	}

	return results, nil
}

// GetCartridgesByCategory returns cartridges by category
func (s *CartridgeRepoServer) GetCartridgesByCategory(category string) ([]CartridgeInfo, error) {
	all, err := s.TransformToCartridgeArray()
	if err != nil {
		return nil, err
	}

	results := make([]CartridgeInfo, 0)
	for _, c := range all {
		for _, cat := range c.Categories {
			if cat == category {
				results = append(results, c)
				break
			}
		}
	}
	return results, nil
}

// GetCartridgesByCap returns cartridges that provide a specific cap.
//
// The request URN is parsed via NewCapUrnFromString; each declared
// cartridge cap is parsed too and asked IsDispatchable — "can this declared
// candidate serve the request?" (it takes at least what is sent, gives at
// least what is needed, has the tags asked for; a side the request leaves
// open is not asked about). This is deliberately looser than the equivalence
// used to resolve an alias to its exact cap: here everything capable is
// enumerated. Malformed input or declared URNs are returned as ParseError,
// never silently ignored.
func (s *CartridgeRepoServer) GetCartridgesByCap(capUrn string) ([]CartridgeInfo, error) {
	requested, err := urn.NewCapUrnFromString(capUrn)
	if err != nil {
		return nil, NewParseError(fmt.Sprintf(
			"GetCartridgesByCap: invalid cap URN %q: %v", capUrn, err,
		))
	}

	all, err := s.TransformToCartridgeArray()
	if err != nil {
		return nil, err
	}

	results := make([]CartridgeInfo, 0)
	for _, c := range all {
		for _, declared := range c.IterCaps() {
			// Everything capable: the declared cap SERVES the request.
			if declared.Urn.IsDispatchable(requested) {
				results = append(results, c)
				break
			}
		}
	}
	return results, nil
}

// CartridgeKey is the composite (channel, id) cache key. A cartridge id
// is unique within a channel but can appear in both channels at the
// same time.
type CartridgeKey struct {
	Channel CartridgeChannel
	Id      string
}

// CartridgeRepoCache holds cached cartridge repository data, keyed by
// (channel, id) so the same id can independently coexist in release
// and nightly with separate metadata/versions.
type CartridgeRepoCache struct {
	cartridges      map[CartridgeKey]CartridgeInfo
	capToCartridges map[string][]CartridgeKey
	lastUpdated     time.Time
	repoUrl         string
}

// CartridgeRepo is a service for fetching and caching cartridge repository data
type CartridgeRepo struct {
	httpClient *http.Client
	caches     map[string]*CartridgeRepoCache
	// charters is the charter of every registry synced, by anchor.
	charters    map[string]*Charter
	cacheTTL    time.Duration
	offlineFlag atomic.Bool
	mu          sync.RWMutex
}

// NewCartridgeRepo creates a new cartridge repo service
func NewCartridgeRepo(cacheTTLSeconds uint64) *CartridgeRepo {
	return &CartridgeRepo{
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
		caches:   make(map[string]*CartridgeRepoCache),
		charters: make(map[string]*Charter),
		cacheTTL: time.Duration(cacheTTLSeconds) * time.Second,
	}
}

// Charter is the charter of a registry this repo has synced, by anchor.
func (r *CartridgeRepo) Charter(anchor string) (*Charter, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	charter, ok := r.charters[anchor]
	return charter, ok
}

// admitCharter holds a charter as anchor's. A SLUG IS ONE REGISTRY'S: charters
// are unique by slug where they are issued, so a second anchor whose charter
// names a slug another registry's charter already holds is an invalid state,
// and is refused rather than given that registry's folder. The check and the
// insert are one step under one lock. Matches Rust:
// CartridgeRepo::admit_charter.
func (r *CartridgeRepo) admitCharter(anchor string, charter *Charter) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for heldAnchor, held := range r.charters {
		if heldAnchor != anchor && held.Slug == charter.Slug {
			return NewCharterRefusedError(fmt.Sprintf(
				"the charter of %s names the slug '%s', which the charter of %s already holds",
				anchor, charter.Slug, heldAnchor,
			))
		}
	}
	r.charters[anchor] = charter
	return nil
}

// SetOffline sets the offline flag. When true, all registry fetches are blocked.
func (r *CartridgeRepo) SetOffline(offline bool) {
	r.offlineFlag.Store(offline)
}

// fetchRegistry fetches a registry's charter from its anchor, then the
// channel-partitioned cartridge manifest from where the charter says it is,
// and flattens it through CartridgeRepoServer into the
// CartridgeRegistryResponse shape the cache expects (one CartridgeInfo per
// (channel, id) pair).
//
// The charter comes first and decides everything after it: a URL with no
// charter, or one whose charter is not this registry's, is never asked for a
// manifest. The manifest must name the anchor as its registry and the fabric
// the charter names as its fabric.
//
// A manifest that cannot be read — any status but 200, 404 included, a
// network failure, a body that is not JSON or not this schema — is an error
// naming the registry and the manifest's URL. A registry with no cartridges is
// a manifest that lists none, never a manifest that is not there: read as
// empty, a missing manifest would say no cartridge provides caps the registry
// does provide once it is published. There is no fallback to a stale cache shape — the manifest is the
// source of truth. Matches Rust: CartridgeRepo::fetch_registry (which also
// verifies the charter's and the manifest's signatures; see charter.go).
func (r *CartridgeRepo) fetchRegistry(repoUrl string) (*CartridgeRegistryResponse, error) {
	if r.offlineFlag.Load() {
		return nil, NewNetworkBlockedError(fmt.Sprintf(
			"Network access blocked by policy — cannot fetch cartridge registry '%s'", repoUrl,
		))
	}

	fetched, err := FetchCharter(r.httpClient, repoUrl, RegistryKindCartridges)
	if err != nil {
		return nil, charterFetchError(err)
	}
	charter := fetched.Charter
	manifestURL, err := charter.Location("manifest", map[string]string{
		"registry_version": strconv.FormatUint(uint64(CartridgeRegistryVersion), 10),
	})
	if err != nil {
		return nil, NewCharterRefusedError(fmt.Sprintf("the charter of %s: %v", repoUrl, err))
	}
	if err := r.admitCharter(repoUrl, charter); err != nil {
		return nil, err
	}

	// The manifest is mutable; a CDN may hold an older publish. A fresh
	// cache-bust token forces one origin read per sync.
	resp, err := r.httpClient.Get(fmt.Sprintf("%s?cb=%d", manifestURL, time.Now().UnixMilli()))
	if err != nil {
		return nil, NewHttpError(fmt.Sprintf("Failed to fetch the manifest of %s from %s: %v", repoUrl, manifestURL, err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, NewStatusError(manifestURL, resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, NewHttpError(fmt.Sprintf("Failed to read the manifest of %s from %s: %v", repoUrl, manifestURL, err))
	}

	var manifest CartridgeRegistry
	if err := json.Unmarshal(body, &manifest); err != nil {
		return nil, NewParseError(fmt.Sprintf("The manifest of %s at %s did not parse: %v", repoUrl, manifestURL, err))
	}

	// The manifest names its registry by anchor, and its fabric as the
	// charter does — byte-for-byte. A mismatch is a manifest published for
	// another registry, or served under the wrong one; identity downstream
	// depends on these strings, so nothing of it is ingested.
	if manifest.RegistryURL != repoUrl {
		return nil, NewParseError(fmt.Sprintf(
			"The manifest of %s at %s declares registryUrl='%s' — it must be the registry's anchor, byte-for-byte",
			repoUrl, manifestURL, manifest.RegistryURL))
	}
	if charter.Fabric == nil || manifest.FabricRegistryURL != *charter.Fabric {
		return nil, NewParseError(fmt.Sprintf(
			"The manifest of %s at %s declares fabricRegistryUrl='%s', and its charter names the fabric %v",
			repoUrl, manifestURL, manifest.FabricRegistryURL, charter.Fabric))
	}

	server, err := NewCartridgeRepoServer(manifest)
	if err != nil {
		var repoErr *CartridgeRepoError
		if errors.As(err, &repoErr) && repoErr.Kind == "ParseError" {
			return nil, NewParseError(fmt.Sprintf("The manifest of %s at %s: %s", repoUrl, manifestURL, repoErr.Message))
		}
		return nil, err
	}
	return server.GetCartridges()
}

// updateCache updates cache from a registry response.
//
// Each entry's Channel must be set on arrival — the flat response is
// produced by the server transformer that walks the v5.0 channel-
// partitioned source. Cache key is (channel, id). The cap-to-cartridges
// index keys on the *normalized* tagged-URN form (parse via
// NewCapUrnFromString, then String()) and stores CartridgeKey
// references so suggestions preserve channel provenance.
func (r *CartridgeRepo) updateCache(repoUrl string, registry *CartridgeRegistryResponse) error {
	cartridges := make(map[CartridgeKey]CartridgeInfo)
	capToCartridges := make(map[string][]CartridgeKey)

	for _, cartridgeInfo := range registry.Cartridges {
		if cartridgeInfo.Channel != CartridgeChannelRelease &&
			cartridgeInfo.Channel != CartridgeChannelNightly {
			return NewParseError(fmt.Sprintf(
				"cartridge %s: invalid or missing channel %q",
				cartridgeInfo.Id, cartridgeInfo.Channel,
			))
		}
		key := CartridgeKey{Channel: cartridgeInfo.Channel, Id: cartridgeInfo.Id}
		for _, declared := range cartridgeInfo.IterCaps() {
			normalized := declared.Urn.String()
			capToCartridges[normalized] = append(capToCartridges[normalized], key)
		}
		cartridges[key] = cartridgeInfo
	}

	r.mu.Lock()
	r.caches[repoUrl] = &CartridgeRepoCache{
		cartridges:      cartridges,
		capToCartridges: capToCartridges,
		lastUpdated:     time.Now(),
		repoUrl:         repoUrl,
	}
	r.mu.Unlock()
	return nil
}

// SyncRepos syncs cartridge data from the given repository URLs.
//
// Every registry is synced, a bad one not stalling the others, and every one
// that could not be read or indexed is in the error returned, naming the
// registry and the cause. A registry that could not be read holds no
// cartridges in the cache; the caller fails on the error rather than treat it
// as a registry with none.
func (r *CartridgeRepo) SyncRepos(repoUrls []string) error {
	var failures []error
	for _, repoUrl := range repoUrls {
		registry, err := r.fetchRegistry(repoUrl)
		if err != nil {
			failures = append(failures, fmt.Errorf("cartridge registry %s could not be read: %w", repoUrl, err))
			continue
		}
		if err := r.updateCache(repoUrl, registry); err != nil {
			failures = append(failures, fmt.Errorf("cartridge registry %s could not be indexed: %w", repoUrl, err))
		}
	}
	return errors.Join(failures...)
}

// isCacheStale checks if a cache is stale
func (r *CartridgeRepo) isCacheStale(cache *CartridgeRepoCache) bool {
	return time.Since(cache.lastUpdated) > r.cacheTTL
}

// GetSuggestionsForCap gets cartridge suggestions for a cap URN.
//
// The request URN is parsed via NewCapUrnFromString; the parsed-and-
// re-serialized form is the canonical key used to look up the
// cap-to-cartridges index. Each declared cap is parsed and matched on
// IsEquivalent (suggestion lookup uses exact-match URNs). A malformed
// input URN logs and returns an empty result rather than masking the
// error.
func (r *CartridgeRepo) GetSuggestionsForCap(capUrn string) []CartridgeSuggestion {
	requested, err := urn.NewCapUrnFromString(capUrn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "GetSuggestionsForCap: invalid cap URN %q: %v\n", capUrn, err)
		return []CartridgeSuggestion{}
	}
	normalized := requested.String()

	r.mu.RLock()
	defer r.mu.RUnlock()

	suggestions := make([]CartridgeSuggestion, 0)

	for _, cache := range r.caches {
		keys, ok := cache.capToCartridges[normalized]
		if !ok {
			continue
		}

		for _, key := range keys {
			cartridge, ok := cache.cartridges[key]
			if !ok {
				continue
			}

			for _, capInfo := range cartridge.IterCaps() {
				if !capInfo.Urn.IsEquivalent(requested) {
					continue
				}
				pageUrl := cartridge.PageUrl
				if pageUrl == "" {
					pageUrl = cache.repoUrl
				}
				suggestions = append(suggestions, CartridgeSuggestion{
					CartridgeId:          key.Id,
					CartridgeName:        cartridge.Name,
					CartridgeDescription: cartridge.Description,
					CapUrn:               normalized,
					CapTitle:             capInfo.Title,
					LatestVersion:        cartridge.Version,
					RepoUrl:              cache.repoUrl,
					PageUrl:              pageUrl,
					Channel:              key.Channel,
				})
				break
			}
		}
	}

	return suggestions
}

// GetAllCartridges gets all available cartridges from all repos.
// Channel provenance is on each CartridgeInfo so consumers can render
// the release/nightly distinction without a separate lookup.
func (r *CartridgeRepo) GetAllCartridges() []CartridgeInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	cartridges := make([]CartridgeInfo, 0)
	for _, cache := range r.caches {
		for _, cartridge := range cache.cartridges {
			cartridges = append(cartridges, cartridge)
		}
	}
	return cartridges
}

// GetAllAvailableCaps gets all caps available from cartridges
func (r *CartridgeRepo) GetAllAvailableCaps() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	capsSet := make(map[string]bool)
	for _, cache := range r.caches {
		for cap := range cache.capToCartridges {
			capsSet[cap] = true
		}
	}

	caps := make([]string, 0, len(capsSet))
	for cap := range capsSet {
		caps = append(caps, cap)
	}
	sort.Strings(caps)
	return caps
}

// NeedsSync checks if any repo needs syncing (cache missing or stale)
func (r *CartridgeRepo) NeedsSync(repoUrls []string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()

	for _, repoUrl := range repoUrls {
		cache, ok := r.caches[repoUrl]
		if !ok {
			return true
		}
		if r.isCacheStale(cache) {
			return true
		}
	}
	return false
}

// GetCartridge gets cartridge info by (channel, id). Channel is
// required because the same id can independently exist in both
// channels with different versions/metadata.
func (r *CartridgeRepo) GetCartridge(channel CartridgeChannel, cartridgeId string) *CartridgeInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	key := CartridgeKey{Channel: channel, Id: cartridgeId}
	for _, cache := range r.caches {
		if cartridge, ok := cache.cartridges[key]; ok {
			return &cartridge
		}
	}
	return nil
}

// GetSuggestionsForMissingCaps returns suggestions for caps that aren't currently available.
func (r *CartridgeRepo) GetSuggestionsForMissingCaps(availableCaps, requestedCaps []string) []CartridgeSuggestion {
	availableSet := make(map[string]bool, len(availableCaps))
	for _, cap := range availableCaps {
		availableSet[cap] = true
	}

	var suggestions []CartridgeSuggestion
	for _, capUrn := range requestedCaps {
		if !availableSet[capUrn] {
			suggestions = append(suggestions, r.GetSuggestionsForCap(capUrn)...)
		}
	}
	return suggestions
}
