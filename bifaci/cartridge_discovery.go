package bifaci

// Shared cartridge discovery.
//
// The on-disk scan + identity validation + HELLO probe that classifies each
// installed cartridge version directory as attachable (Directory) or
// Incompatible. A bundled cartridge is not probed: its build's signed bundle
// manifest records what the probe would learn, and its bytes are held to that
// manifest when a host starts it. This is the single source of truth used by
// BOTH the engine
// (for its bundled cartridges/ tree) and the daemon (for the user-installed
// cartridge tree). Keeping one implementation guarantees the two hosts accept
// exactly the same cartridges and reject the rest with byte-identical verdicts.
//
// Managed layout (relative to the root passed to DiscoverCartridges):
// {root}/{slug}/{channel}/{name}/{version}/cartridge.json.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	model "github.com/machinefabric/capdag-go/formal"
)

// ProbeStderrTail is how much of what a probed cartridge writes on stderr is
// kept: the end of it, where a crash or a refusal says why.
const ProbeStderrTail = 4096

// probeStderr is a probed cartridge's stderr, drained to its end, keeping
// the last ProbeStderrTail bytes.
type probeStderr struct {
	mu    sync.Mutex
	bytes []byte
	done  chan struct{}
}

func drainProbeStderr(stream io.Reader) *probeStderr {
	tail := &probeStderr{done: make(chan struct{})}
	go func() {
		defer close(tail.done)
		buffer := make([]byte, 4096)
		for {
			read, err := stream.Read(buffer)
			tail.mu.Lock()
			tail.bytes = append(tail.bytes, buffer[:read]...)
			if len(tail.bytes) > ProbeStderrTail {
				tail.bytes = tail.bytes[len(tail.bytes)-ProbeStderrTail:]
			}
			tail.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	return tail
}

// stderrDrainGrace is how long the drain is given to read the last lines a
// stopped cartridge wrote. Mirrors the reference STDERR_DRAIN_GRACE.
const stderrDrainGrace = 500 * time.Millisecond

// wait waits for the drain to end. The end of a stopped process ends its
// stderr; a descendant that still holds it keeps it open, and what was read
// within stderrDrainGrace is what there is then.
func (t *probeStderr) wait() {
	clock := time.NewTimer(stderrDrainGrace)
	defer clock.Stop()
	select {
	case <-t.done:
	case <-clock.C:
	}
}

// quote is message, followed by what the cartridge wrote on stderr when it
// wrote anything. Call it once the process has been stopped.
func (t *probeStderr) quote(message string) string {
	t.wait()
	t.mu.Lock()
	defer t.mu.Unlock()
	text := string(t.bytes)
	if strings.TrimSpace(text) == "" {
		return message
	}
	return fmt.Sprintf("%s\n--- cartridge stderr (last %d bytes) ---\n%s", message, len(t.bytes), strings.TrimRight(text, " \t\r\n"))
}

// DiscoveryIdentity is the identity a host accepts cartridges for. A cartridge
// whose cartridge.json diverges from this on channel, registry URL, registry
// scheme, or fabric manifest version is surfaced as Incompatible — never hosted.
type DiscoveryIdentity struct {
	Channel CartridgeChannel
	// RegistryURL is non-nil for release/nightly hosts, nil for dev hosts
	// (cartridges then live under the reserved dev slug and any registry
	// scheme is allowed).
	RegistryURL           *string
	FabricManifestVersion uint32
	// CartridgeRegistryVersion is the registry regime version this host speaks —
	// an on-disk PATH level: cartridges live under
	// {slug}/v{CartridgeRegistryVersion}/{channel}/…, pinned like the channel so
	// a v1 host never scans a v2 cartridge tree.
	CartridgeRegistryVersion uint32
	// Bundle is what proves the bundled cartridges under the root being
	// scanned. Carried rather than looked up, because verification is one act
	// per discovery and because the caller is the only thing that knows what
	// this root IS: a build's own bundled-cartridges tree carries a verified
	// manifest, and the operator's installed-cartridges directory carries
	// NoBundle — so a cartridge claiming to be bundled while sitting there is
	// refused for exactly that reason instead of being hosted because nobody
	// asked.
	Bundle BundleProof
}

// DiscoveredCartridgeKind discriminates the two classifications of a discovered
// cartridge version directory.
type DiscoveredCartridgeKind int

const (
	// DiscoveredCartridgeDirectory: passed every identity check, and its caps
	// are known: from its HELLO probe, or, for a bundled cartridge, from its
	// build's signed bundle manifest. Its caps will be registered for dispatch.
	DiscoveredCartridgeDirectory DiscoveredCartridgeKind = iota
	// DiscoveredCartridgeIncompatible: found on disk but failed a check. NOT
	// spawned, caps never enter the dispatch graph; surfaced with a structured
	// AttachmentError so the UI can render the reason. This is the uniform
	// surface for every discovery-time rejection — no silent log-and-skip.
	DiscoveredCartridgeIncompatible
)

// DiscoveredCartridge is a discovered cartridge version directory, classified.
//
// When Kind == DiscoveredCartridgeDirectory: EntryPoint and CapGroups are set,
// Error is nil. When Kind == DiscoveredCartridgeIncompatible: Error is set,
// EntryPoint/CapGroups are absent.
type DiscoveredCartridge struct {
	Kind       DiscoveredCartridgeKind
	EntryPoint string
	// Interpreter is, for a Directory cartridge whose dev install recorded
	// one (CartridgeJson.Interpreter), the interpreter its script entry runs
	// under; empty for none.
	Interpreter string
	VersionDir  string
	Id          string
	Channel     CartridgeChannel
	RegistryURL *string
	Version     string
	CapGroups   []CapGroup
	// BundleSHA256 is, for a bundled Directory cartridge, the directory hash
	// its build's signed bundle manifest records; nil for an installed or dev
	// one, and for an Incompatible one.
	//
	// Discovery does not hash a bundled cartridge. A host holds its directory
	// to this value each time it starts the cartridge (VerifyBundledContent),
	// and refuses to start one that was changed.
	BundleSHA256 *string
	Error        *CartridgeAttachmentError
}

// AttachTerms is what a host holds a cartridge to before it attaches it, from
// what the cartridge's cartridge.json says: the part of a host's identity that
// CartridgeAdmission reads.
type AttachTerms struct {
	Channel               CartridgeChannel
	FabricManifestVersion uint32
	// Bundle is what proves a cartridge that says it was bundled; see
	// DiscoveryIdentity.Bundle.
	Bundle BundleProof
}

// AttachTerms is the terms this host attaches cartridges on.
func (identity *DiscoveryIdentity) AttachTerms() AttachTerms {
	return AttachTerms{
		Channel:               identity.Channel,
		FabricManifestVersion: identity.FabricManifestVersion,
		Bundle:                identity.Bundle,
	}
}

// Refusal is why a host does not attach a cartridge.
type Refusal struct {
	Kind    CartridgeAttachmentErrorKind
	Message string
}

// At is the refusal as the attachment error a roster carries.
func (r *Refusal) At(detectedAtUnixSeconds int64) *CartridgeAttachmentError {
	return &CartridgeAttachmentError{
		Kind:                  r.Kind,
		Message:               r.Message,
		DetectedAtUnixSeconds: detectedAtUnixSeconds,
	}
}

// CartridgeAdmission is whether, and how, a cartridge whose cartridge.json
// reads as cj is attached under terms. A non-nil Refusal says why it is not.
// Otherwise a bundled cartridge comes back with what its build's signed bundle
// manifest records of it, which it is attached as: its caps are the recorded
// ones, and a host holds its directory to the recorded hash each time it
// starts it (VerifyBundledContent). Any other cartridge comes back with nil,
// and the host learns its caps by starting it.
//
// The one rule every host decides by: discovery's roster and a run that
// attaches the installed cartridge a cap needs both call it, so a cartridge
// one of them refuses is never run by the other. It reads nothing on disk.
func CartridgeAdmission(cj *CartridgeJson, terms AttachTerms) (*BundledCartridge, *Refusal) {
	if cj.Channel != string(terms.Channel) {
		return nil, &Refusal{
			Kind: CartridgeAttachmentErrorKindMisplaced,
			Message: fmt.Sprintf(
				"Channel mismatch: cartridge declares '%s' but host is pinned to '%s'. Release and nightly artefacts must not mix.",
				cj.Channel, terms.Channel,
			),
		}
	}

	// NO registry pin: the host's baked registry does NOT restrict which
	// registries' cartridges are attached. Whether a version is actually
	// LISTED upstream is the verdict layer's call.

	bundled := cj.InstalledFrom != nil && *cj.InstalledFrom == CartridgeInstallSourceBundle
	if cj.FabricManifestVersion != terms.FabricManifestVersion {
		ours := terms.FabricManifestVersion
		// What to do differs by where the cartridge came from, told as every
		// host tells it: `installed_from: bundle` is the one provenance with
		// meaning, and otherwise a RegistryURL is a registry install and none
		// a dev cartridge.
		var remedy string
		switch {
		case bundled:
			remedy = "The build that bundled it is inconsistent: its bundle holds a cartridge for another fabric manifest."
		case cj.RegistryURL != nil:
			remedy = "It needs an update from its registry."
		default:
			remedy = fmt.Sprintf("Rebuild it with MFR_FABRIC_MANIFEST_VERSION=%d and install it again.", ours)
		}
		return nil, &Refusal{
			Kind: CartridgeAttachmentErrorKindFabricManifestVersionMismatch,
			Message: fmt.Sprintf(
				"%s %s was installed for fabric manifest %d, and this host reads fabric manifest %d. %s",
				cj.Name, cj.Version, cj.FabricManifestVersion, ours, remedy,
			),
		}
	}

	// A bundled cartridge. A cartridge marked `installed_from: bundle` is
	// shipped INSIDE this build, not user-installed, and has no upstream
	// registry to verify against — so it needs its own proof.
	//
	// ONE mechanism, on every platform: the build's signed bundle manifest.
	// The proof was established when this host started (see BundleProof); here
	// it is applied to the cartridge in hand. Apple's signature still matters,
	// and it is what stops the operating system warning a user; it is not what
	// decides whether code runs here.
	//
	// The manifest records what a probe would learn — the caps the cartridge
	// advertises, and the fabric manifest version it was built for — so the
	// cartridge is attached from that record without being started or hashed.
	if bundled {
		recorded, err := terms.Bundle.Admit(cj.Name, cj.Version, cj.Channel)
		if err != nil {
			return nil, &Refusal{
				Kind:    CartridgeAttachmentErrorKindMisplaced,
				Message: fmt.Sprintf("bundled cartridge integrity check failed: %v", err),
			}
		}
		// cartridge.json is outside the hash, so what it says of the fabric was
		// checked above only as far as it goes: the signed record is what is
		// believed.
		if recorded.FabricManifestVersion != terms.FabricManifestVersion {
			return nil, &Refusal{
				Kind: CartridgeAttachmentErrorKindFabricManifestVersionMismatch,
				Message: fmt.Sprintf(
					"%s %s was built for fabric manifest %d, as its build's signed bundle manifest records, and this host reads fabric manifest %d. The build that bundled it is inconsistent: its bundle holds a cartridge for another fabric manifest.",
					cj.Name, cj.Version, recorded.FabricManifestVersion, terms.FabricManifestVersion,
				),
			}
		}
		return &recorded, nil
	}

	return nil, nil
}

// NewestVersionDir is the newest of a cartridge's installed version
// directories, by their names, in the order the registry gives versions
// (compareVersions: dotted numbers compared as numbers, so 1.174.0 is newer
// than 1.99.0). A host attaches this one of a dev cartridge's versions,
// whatever it was built for. Empty for no directories.
func NewestVersionDir(versionDirs []string) string {
	newest := ""
	for _, dir := range versionDirs {
		if newest == "" || compareVersions(filepath.Base(dir), filepath.Base(newest)) > 0 {
			newest = dir
		}
	}
	return newest
}

// HeldVersionDir is the one of a registry cartridge's version directories in
// folder that a host reading fabric manifest pin shows, and runs when it is
// admitted: the newest built for that manifest, whatever lies beside it; else a
// version whose record cannot be read, which is refused and never looked past;
// else the newest, which needs an update for this host. Which one is the proved
// model's to say (CapDAG.Registry.Held). Empty for no directories.
func HeldVersionDir(versionDirs []string, folder RegistryFolder, pin uint32) string {
	dirs := append([]string(nil), versionDirs...)
	sort.SliceStable(dirs, func(i, j int) bool {
		return compareVersions(filepath.Base(dirs[i]), filepath.Base(dirs[j])) > 0
	})
	versions := make([]model.InstalledVersion, len(dirs))
	for i, dir := range dirs {
		cj, err := ReadCartridgeJsonFromDir(dir, folder)
		// What a bundled one is held to is for CartridgeAdmission to say.
		if err != nil || (cj.InstalledFrom != nil && *cj.InstalledFrom == CartridgeInstallSourceBundle) {
			versions[i] = model.InstalledVersionUnreadable{}
			continue
		}
		versions[i] = model.InstalledVersionBuiltFor{Manifest: new(big.Int).SetUint64(uint64(cj.FabricManifestVersion))}
	}
	taken, err := model.TakeVersion(versions, new(big.Int).SetUint64(uint64(pin)))
	if err != nil {
		panic(fmt.Sprintf("BUG: the model of installed versions failed: %v", err))
	}
	switch t := taken.(type) {
	case model.TakenVersionRuns:
		return dirs[t.At.Int64()]
	case model.TakenVersionUnreadable:
		return dirs[t.At.Int64()]
	case model.TakenVersionOtherManifest:
		return dirs[t.At.Int64()]
	default:
		return ""
	}
}

// unixSecondsNow is the current wall-clock time as Unix seconds, for stamping
// CartridgeAttachmentError.DetectedAtUnixSeconds.
func unixSecondsNow() int64 {
	return time.Now().Unix()
}

// ProbeCartridgeCapGroups probes a cartridge binary for its capability surface.
//
// Spawns the binary, performs the bifaci HELLO handshake, parses the manifest,
// returns its full cap_groups, then kills the process. A binary that fails to
// spawn, fails HELLO, or returns an unparseable manifest is an error — the
// caller surfaces it as HandshakeFailed.
//
// interpreter is the one its install recorded for a script entry (empty for
// none), so the probe starts the cartridge as its host will.
//
// One that is alive and has not greeted within the time a host gives a start
// (CartridgeStartTimeout) is an error too: it is stopped.
func ProbeCartridgeCapGroups(path string, interpreter string) ([]CapGroup, error) {
	return probeWithin(context.Background(), path, interpreter, CartridgeStartTimeout)
}

// probeWithin is ProbeCartridgeCapGroups, giving the cartridge limit to greet.
// It is stopped when ctx ends.
func probeWithin(ctx context.Context, path string, interpreter string, limit time.Duration) ([]CapGroup, error) {
	cmd := Command(path, interpreter)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("cartridge '%s' stdin pipe: %w", path, err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("cartridge '%s' stdout pipe: %w", path, err)
	}
	// Its stderr is never this process's: whoever ran it owns that stream.
	// It is drained, and its end quoted if the probe fails (mirrors the
	// reference's launch::drain_stderr_tail).
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("cartridge '%s' stderr pipe: %w", path, err)
	}

	if err := StartCartridge(cmd); err != nil {
		return nil, fmt.Errorf("failed to spawn cartridge '%s': %w", path, err)
	}
	tail := drainProbeStderr(stderr)
	// SIGKILL immediately once we are done — we have (or failed to get) the
	// manifest and don't wait for a clean exit. The drain ends with the
	// process, before Wait closes the pipe. Whatever comes of it, the cartridge is stopped with what it started, and
	// never once it was waited for: its id may be another's then.
	var ending sync.Mutex
	waitedFor := false
	kill := func() {
		ending.Lock()
		defer ending.Unlock()
		if !waitedFor {
			stopGroup(cmd)
		}
	}
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		kill()
		tail.wait()
		ending.Lock()
		waitedFor = true
		ending.Unlock()
		_ = cmd.Wait()
	}
	defer stop()

	reader := NewFrameReader(stdout)
	writer := NewFrameWriter(stdin)

	// Stopping the process ends its output, which ends the read that waits on it.
	var late atomic.Bool
	clock := time.AfterFunc(limit, func() {
		late.Store(true)
		kill()
	})
	unwatch := context.AfterFunc(ctx, kill)
	manifest, limits, _, err := HandshakeInitiate(reader, writer)
	unwatch()
	clock.Stop()
	if err != nil {
		stop()
		why := fmt.Sprintf("cartridge '%s' HELLO failed: %v", path, err)
		if late.Load() {
			why = fmt.Sprintf("cartridge '%s' was started but did not greet its host within %v s, so it was stopped", path, limit.Seconds())
		}
		return nil, fmt.Errorf("%s", tail.quote(why))
	}
	reader.SetLimits(limits)
	writer.SetLimits(limits)

	capGroups, err := parseCapGroupsFromManifest(manifest)
	if err != nil {
		return nil, fmt.Errorf("cartridge '%s' invalid manifest: %w", path, err)
	}
	return capGroups, nil
}

// DiscoverCartridges discovers every cartridge under {cartridgesRoot}/{slug}/
// {channel}/, scanning EVERY registry folder present on disk (full parity). The
// host's baked RegistryURL does NOT restrict which folders are scanned; each
// cartridge is validated in place against the registry folder it sits under,
// as the charter stored in that folder names it (the charter rule in
// ReadCartridgeJsonFromDir). The channel folder IS pinned to the host's
// channel — release and nightly artefacts never mix.
//
// An empty/absent scan root is not an error — it yields an empty roster. A real
// IO failure reading an existing scan root IS an error (it would otherwise
// masquerade as "no cartridges installed").
func DiscoverCartridges(cartridgesRoot string, identity *DiscoveryIdentity) ([]DiscoveredCartridge, error) {
	return discoverWithin(cartridgesRoot, identity, CartridgeStartTimeout)
}

// greetedTogether is how many cartridges are greeted at the same time.
const greetedTogether = 8

// scannedCartridge is a cartridge the scan came to: classified by what is on
// disk, or, with toGreet set, one that has to be started to say what it can do.
type scannedCartridge struct {
	classified DiscoveredCartridge
	toGreet    *cartridgeToGreet
}

type cartridgeToGreet struct {
	versionDir string
	cartridge  *CartridgeJson
}

// discoverWithin is DiscoverCartridges, giving each cartridge it starts limit
// to greet. They are greeted side by side, so that cartridges that never answer
// are waited for together and not one after another; the roster keeps the
// scan's order.
func discoverWithin(cartridgesRoot string, identity *DiscoveryIdentity, limit time.Duration) ([]DiscoveredCartridge, error) {
	scanned, err := scanCartridges(cartridgesRoot, identity)
	if err != nil {
		return nil, err
	}
	discovered := make([]DiscoveredCartridge, len(scanned))
	places := make(chan struct{}, greetedTogether)
	var greetings sync.WaitGroup
	for i, found := range scanned {
		if found.toGreet == nil {
			discovered[i] = found.classified
			continue
		}
		greetings.Add(1)
		go func(i int, toGreet *cartridgeToGreet) {
			defer greetings.Done()
			places <- struct{}{}
			defer func() { <-places }()
			discovered[i] = toGreet.greet(context.Background(), limit)
		}(i, found.toGreet)
	}
	greetings.Wait()
	return discovered, nil
}

// scanCartridges reads the tree of installed cartridges, starting none.
func scanCartridges(cartridgesRoot string, identity *DiscoveryIdentity) ([]scannedCartridge, error) {
	var scanned []scannedCartridge

	info, err := os.Stat(cartridgesRoot)
	if err != nil || !info.IsDir() {
		return nil, nil
	}

	slugEntries, err := os.ReadDir(cartridgesRoot)
	if err != nil {
		return nil, fmt.Errorf("read_dir(%s): %w", cartridgesRoot, err)
	}

	for _, slugEntry := range slugEntries {
		slugDir := filepath.Join(cartridgesRoot, slugEntry.Name())
		if !slugEntry.IsDir() {
			if slugEntry.Name() != ".DS_Store" {
				fmt.Fprintf(os.Stderr, "Unmanaged file in cartridges root — only registry-slug / dev directories belong here: %s\n", slugDir)
			}
			continue
		}
		// The folder is what its stored charter names, never what its own
		// name says. A folder whose charter is missing or refused still has
		// its cartridges surfaced — each as misplaced, with the reason — so
		// the operator sees what is there and why none of it runs.
		folder, folderErr := OpenRegistryFolder(slugDir)
		// {slug}/v{CartridgeRegistryVersion}/{channel}/… — the registry regime
		// version is a path level pinned to the host's version (like channel).
		scanRoot := filepath.Join(slugDir, fmt.Sprintf("v%d", identity.CartridgeRegistryVersion), string(identity.Channel))
		if fi, err := os.Stat(scanRoot); err != nil || !fi.IsDir() {
			// This slug has no subtree for the host's (version, channel) — skip.
			continue
		}
		if err := scanChannelRoot(scanRoot, slugDir, folder, folderErr, identity, &scanned); err != nil {
			return nil, err
		}
	}

	return scanned, nil
}

// scanChannelRoot scans one {slug}/{channel}/ root: classify each cartridge name
// directory's newest version against the host identity and the registry folder
// it sits under. folder is that folder, opened through the charter stored in
// it, or folderErr why it could not be — passed through so the charter rule is
// enforced per cartridge. Appends results to scanned.
func scanChannelRoot(scanRoot, slugDir string, folder RegistryFolder, folderErr error, identity *DiscoveryIdentity, scanned *[]scannedCartridge) error {
	nameEntries, err := os.ReadDir(scanRoot)
	if err != nil {
		return fmt.Errorf("read_dir(%s): %w", scanRoot, err)
	}

	for _, entry := range nameEntries {
		nameDir := filepath.Join(scanRoot, entry.Name())
		if !entry.IsDir() {
			if entry.Name() != ".DS_Store" {
				fmt.Fprintf(os.Stderr, "Unmanaged file in {slug}/{channel}/ — only cartridge name directories belong here: %s\n", nameDir)
			}
			continue
		}

		subEntries, err := os.ReadDir(nameDir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Cannot read cartridge name directory %s: %v\n", nameDir, err)
			continue
		}

		var versionDirs []string
		for _, sub := range subEntries {
			subPath := filepath.Join(nameDir, sub.Name())
			if sub.IsDir() {
				versionDirs = append(versionDirs, subPath)
			} else if sub.Name() != ".DS_Store" {
				fmt.Fprintf(os.Stderr, "Unmanaged file inside cartridge name directory — only version directories belong here: %s\n", subPath)
			}
		}

		if len(versionDirs) == 0 {
			fmt.Fprintf(os.Stderr, "Cartridge name directory contains no version subdirectories: %s\n", nameDir)
			continue
		}

		versionDir := NewestVersionDir(versionDirs)
		if folderErr == nil && folder.Charter != nil {
			versionDir = HeldVersionDir(versionDirs, folder, identity.FabricManifestVersion)
		}

		pathDerivedName := filepath.Base(nameDir)
		pathDerivedVersion := filepath.Base(versionDir)
		detectedAt := unixSecondsNow()

		// A folder with no charter that reads makes every cartridge in it
		// misplaced, for the charter's reason.
		if folderErr != nil {
			fmt.Fprintf(os.Stderr, "registry folder %s has no charter that reads (%s) — surfacing as incompatible: %v\n", slugDir, versionDir, folderErr)
			*scanned = append(*scanned, scannedCartridge{classified: DiscoveredCartridge{
				Kind:       DiscoveredCartridgeIncompatible,
				VersionDir: versionDir,
				Id:         pathDerivedName,
				Channel:    identity.Channel,
				Version:    pathDerivedVersion,
				Error: &CartridgeAttachmentError{
					Kind:                  CartridgeAttachmentErrorKindMisplaced,
					Message:               fmt.Sprintf("the registry folder %s has no charter that reads: %v", slugDir, folderErr),
					DetectedAtUnixSeconds: detectedAt,
				},
			}})
			continue
		}
		// ReadCartridgeJsonFromDir enforces the charter rule against the
		// folder the cartridge ACTUALLY sits in: its declared registry_url
		// must be the folder's anchor. A non-null registry_url under dev/, or
		// another registry's anchor, fails here as misplaced.
		cj, err := ReadCartridgeJsonFromDir(versionDir, folder)
		if err != nil {
			// A folder mismatch is a bad INSTALL CONTEXT, distinct from an
			// unreadable/garbage cartridge.json (ManifestInvalid). Both are
			// surfaced + logged, never hosted.
			kind := CartridgeAttachmentErrorKindManifestInvalid
			var cje *CartridgeJsonError
			if errors.As(err, &cje) && cje.Kind == CartridgeJsonErrorRegistryFolderMismatch {
				kind = CartridgeAttachmentErrorKindMisplaced
			}
			fmt.Fprintf(os.Stderr, "cartridge.json invalid or mis-placed in the registry folder %q (%s) — surfacing as incompatible: %v\n", folder.Slug(), versionDir, err)
			*scanned = append(*scanned, scannedCartridge{classified: DiscoveredCartridge{
				Kind:        DiscoveredCartridgeIncompatible,
				VersionDir:  versionDir,
				Id:          pathDerivedName,
				Channel:     identity.Channel,
				RegistryURL: identity.RegistryURL,
				Version:     pathDerivedVersion,
				Error: &CartridgeAttachmentError{
					Kind:                  kind,
					Message:               fmt.Sprintf("cartridge.json failed to load in the registry folder '%s': %v", folder.Slug(), err),
					DetectedAtUnixSeconds: detectedAt,
				},
			}})
			continue
		}

		recorded, refused := CartridgeAdmission(cj, identity.AttachTerms())
		if refused != nil {
			fmt.Fprintf(os.Stderr, "cartridge refused — surfacing as incompatible: %s %s: %s\n", cj.Name, cj.Version, refused.Message)
			*scanned = append(*scanned, scannedCartridge{classified: DiscoveredCartridge{
				Kind:        DiscoveredCartridgeIncompatible,
				VersionDir:  versionDir,
				Id:          cj.Name,
				Channel:     CartridgeChannel(cj.Channel),
				RegistryURL: cj.RegistryURL,
				Version:     cj.Version,
				Error:       refused.At(detectedAt),
			}})
			continue
		}
		// A bundled cartridge is neither started nor hashed here: its build's
		// signed bundle manifest records the caps a probe would learn, and a
		// host holds its bytes to the recorded hash when it starts it, which is
		// when they are about to run.
		if recorded != nil {
			bundleSHA256 := recorded.SHA256
			*scanned = append(*scanned, scannedCartridge{classified: DiscoveredCartridge{
				Kind:         DiscoveredCartridgeDirectory,
				EntryPoint:   cj.ResolveEntryPoint(versionDir),
				Interpreter:  cj.Interpreter,
				VersionDir:   versionDir,
				Id:           cj.Name,
				Channel:      CartridgeChannel(cj.Channel),
				RegistryURL:  cj.RegistryURL,
				Version:      cj.Version,
				CapGroups:    recorded.CapGroups,
				BundleSHA256: &bundleSHA256,
			}})
			continue
		}

		*scanned = append(*scanned, scannedCartridge{toGreet: &cartridgeToGreet{versionDir: versionDir, cartridge: cj}})
	}

	return nil
}

// greet starts the cartridge for what it can do, and classifies it by whether it
// says so within limit. It is stopped when ctx ends.
func (c *cartridgeToGreet) greet(ctx context.Context, limit time.Duration) DiscoveredCartridge {
	versionDir, cj := c.versionDir, c.cartridge
	entryPoint := cj.ResolveEntryPoint(versionDir)
	capGroups, err := probeWithin(ctx, entryPoint, cj.Interpreter, limit)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to probe cartridge entry point — surfacing as incompatible: %s: %v\n", versionDir, err)
		return DiscoveredCartridge{
			Kind:        DiscoveredCartridgeIncompatible,
			VersionDir:  versionDir,
			Id:          cj.Name,
			Channel:     CartridgeChannel(cj.Channel),
			RegistryURL: cj.RegistryURL,
			Version:     cj.Version,
			Error: &CartridgeAttachmentError{
				Kind:                  CartridgeAttachmentErrorKindHandshakeFailed,
				Message:               fmt.Sprintf("HELLO handshake / cap discovery probe failed: %v", err),
				DetectedAtUnixSeconds: unixSecondsNow(),
			},
		}
	}
	return DiscoveredCartridge{
		Kind:        DiscoveredCartridgeDirectory,
		EntryPoint:  entryPoint,
		Interpreter: cj.Interpreter,
		VersionDir:  versionDir,
		Id:          cj.Name,
		Channel:     CartridgeChannel(cj.Channel),
		RegistryURL: cj.RegistryURL,
		Version:     cj.Version,
		CapGroups:   capGroups,
	}
}
