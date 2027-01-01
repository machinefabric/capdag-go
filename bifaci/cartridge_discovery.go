package bifaci

// Shared cartridge discovery.
//
// A look at the folder (lookAtCartridges) reads what is installed, asks the
// host's policy (DiscoveryPolicy) and what each cartridge said when it greeted
// (Greetings), and classifies each installed version as attachable (Directory)
// or Incompatible. It starts no cartridge, so it waits for none. One that nothing
// refuses or holds back, and that has not greeted yet, is held back for that
// alone, and greeted apart (greetCartridge). A bundled cartridge needs no
// greeting: its build's signed bundle manifest records what it would say, and its
// bytes are held to that manifest when a host starts it. This is the single
// source of truth used by
// BOTH the engine
// (for its bundled cartridges/ tree) and the daemon (for the user-installed
// cartridge tree). Keeping one implementation guarantees the two hosts accept
// exactly the same cartridges and reject the rest with byte-identical verdicts.
//
// Managed layout (relative to the root passed to DiscoverCartridges):
// {root}/{slug}/{channel}/{name}/{version}/cartridge.json.

import (
	"errors"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	model "github.com/machinefabric/capdag-go/formal"
	lungo "github.com/machinefabric/lungo-go"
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

// quote is message, followed by what the cartridge, which has been stopped,
// wrote on stderr when it wrote anything. The drain is given stderrDrainGrace to
// read to its last line: a process it left may hold the stream open, and what
// was read by then is what is quoted.
func (t *probeStderr) quote(message string) string {
	select {
	case <-t.done:
	case <-time.After(stderrDrainGrace):
	}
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
	// Sha256 is the SHA-256 of its directory, part of its identity; empty when
	// the directory cannot be read. Of a bundled cartridge, the one its build's
	// signed bundle manifest records: discovery reads none of its bytes.
	Sha256 string
	// Bundled says that a Directory cartridge is a bundled one: a host holds
	// its directory to Sha256 each time it starts the cartridge
	// (VerifyBundledContent), and refuses to start one that was changed.
	Bundled bool
	// DeclaredCaps are the caps the host knows an Incompatible cartridge
	// declares: those it said when these same bytes last greeted this host, or
	// its build's record of them. Nothing is routed by them; they name the
	// cartridge that would have served.
	DeclaredCaps []string
	Error        *CartridgeAttachmentError
	// standing is where it stands, as the model says it.
	standing model.Standing
	// installation is what its folder held when it was decided, and greetedAs what
	// its greeting is kept under.
	installation installation
	greetedAs    greetingKey
	// filesGone says that its folder holds other files by now, or is gone.
	filesGone bool
}

// FoundCartridge is an installed cartridge, as a policy is asked about it.
type FoundCartridge struct {
	VersionDir string
	Id         string
	Channel    CartridgeChannel
	// RegistryURL is nil for a dev cartridge, and for one whose registry
	// cannot be told.
	RegistryURL *string
	Version     string
	// Sha256 is the SHA-256 of its directory; empty when the directory cannot
	// be read.
	Sha256 string
	// ArrivedUnixSeconds is when its version directory came to be as it is on
	// this machine, by the file system and not by what the package says; nil
	// when the file system does not tell. What a registry said before then says
	// nothing of it (NotListed).
	ArrivedUnixSeconds *int64
}

// Listing is what a cartridge's registry has said of it.
type Listing struct {
	kind    listingKind
	message string
}

type listingKind int

const (
	listingNoAnswer listingKind = iota
	listingListed
	listingNotListed
)

// Listed: its registry lists this version. A dev cartridge has no registry to
// ask, and is listed.
func Listed() Listing { return Listing{kind: listingListed} }

// NotListed: its registry has answered since the cartridge was installed, and
// does not list this version: why, as a person reads it.
func NotListed(message string) Listing { return Listing{listingNotListed, message} }

// NoAnswer: no answer of its registry is held, or only one from before the
// cartridge was installed that does not list it: the cartridge is held back,
// not failed.
func NoAnswer(message string) Listing { return Listing{listingNoAnswer, message} }

// DiscoveryPolicy is what a host's owner knows of the cartridges installed that
// their folders do not say. What it says is weighed before a cartridge is
// started, in the order of these methods, with what is on disk looked at
// between the first and the second; the first that refuses decides. Each
// refusal is its message, and nil is none.
type DiscoveryPolicy interface {
	// CopyOfOwn: it is a copy of a cartridge the app itself brings.
	CopyOfOwn(cartridge *FoundCartridge) *string
	// Quarantined: it is quarantined. entryPoint is the program it starts.
	Quarantined(cartridge *FoundCartridge, entryPoint string) *string
	// Disabled: the operator disabled it.
	Disabled(cartridge *FoundCartridge) *string
	// Listing is what its registry has said of it.
	Listing(cartridge *FoundCartridge) Listing
}

// OpenPolicy is the policy of a tree nobody decides about: what is on disk, and
// the greeting, decide alone. A build's own bundle has it, and the command's
// installed cartridges, which the command asks a registry about when a run
// needs one.
type OpenPolicy struct{}

func (OpenPolicy) CopyOfOwn(*FoundCartridge) *string           { return nil }
func (OpenPolicy) Quarantined(*FoundCartridge, string) *string { return nil }
func (OpenPolicy) Disabled(*FoundCartridge) *string            { return nil }
func (OpenPolicy) Listing(*FoundCartridge) Listing             { return Listed() }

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
	return probeWithin(path, interpreter, CartridgeStartTimeout)
}

// probeWithin is ProbeCartridgeCapGroups, giving the cartridge limit to greet.
func probeWithin(path string, interpreter string, limit time.Duration) ([]CapGroup, error) {
	cmd := Command(path, interpreter)
	// What is said of a failure names no folder: cartridges of the same bytes in
	// several greet once, and share what came of it.
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("it could not be given a stdin: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("it could not be given a stdout: %w", err)
	}
	// Its stderr is never this process's: whoever ran it owns that stream.
	// It is drained, and its end quoted if the probe fails (mirrors the
	// reference's launch::drain_stderr_tail).
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("it could not be given a stderr: %w", err)
	}

	if err := StartCartridge(cmd); err != nil {
		var named *os.PathError
		if errors.As(err, &named) {
			err = named.Err
		}
		return nil, fmt.Errorf("it could not be started: %w", err)
	}
	tail := drainProbeStderr(stderr)
	// It is stopped as soon as it has said what it can do, or failed to. Wait
	// closes this end of its pipes, and waits for the process alone.
	stop := func() {
		_ = endCartridge(cmd.Process)
	}
	defer func() {
		stop()
		_ = cmd.Wait()
	}()

	// The time is kept beside the greeting, not by it: stopping the process does
	// not end a read of output that a process it left holds open.
	type greeted struct {
		capGroups []CapGroup
		err       error
	}
	greeting := make(chan greeted, 1)
	go func() {
		reader, writer := NewFrameReader(stdout), NewFrameWriter(stdin)
		manifest, _, _, err := HandshakeInitiate(reader, writer)
		if err != nil {
			greeting <- greeted{err: fmt.Errorf("it was started and did not greet its host: %v", err)}
			return
		}
		capGroups, err := parseCapGroupsFromManifest(manifest)
		if err != nil {
			err = fmt.Errorf("it greeted its host with a manifest that cannot be taken: %v", err)
		}
		greeting <- greeted{capGroups, err}
	}()
	clock := time.NewTimer(limit)
	defer clock.Stop()
	select {
	case said := <-greeting:
		if said.err == nil {
			return said.capGroups, nil
		}
		stop()
		return nil, errors.New(tail.quote(said.err.Error()))
	case <-clock.C:
		stop()
		return nil, errors.New(tail.quote(fmt.Sprintf(
			"it was started but did not greet its host within %v s, so it was stopped", limit.Seconds())))
	}
}

// DiscoverCartridges discovers every cartridge under {cartridgesRoot}/{slug}/
// v{CartridgeRegistryVersion}/{channel}/, scanning EVERY registry folder present
// on disk (full parity). The host's baked RegistryURL does NOT restrict which
// folders are scanned; each cartridge is validated in place against the registry
// folder it sits under, as the charter stored in that folder names it (the
// charter rule in ReadCartridgeJsonFromDir). The channel folder IS pinned to the
// host's channel — release and nightly artefacts never mix.
//
// Of each cartridge the version the host takes is validated against identity and
// asked of policy, and greeted when neither refuses it and greetings does not hold
// it already. This is one whole answer, for who wants to wait for it: the
// greetings are waited for together, as long as one of them has, and a cartridge
// not reached by then awaits its greeting still. InstalledCartridges waits for
// none.
//
// An empty/absent scan root is not an error — it yields an empty roster. A real
// IO failure reading an existing scan root IS an error (it would otherwise
// masquerade as "no cartridges installed").
func DiscoverCartridges(cartridgesRoot string, identity *DiscoveryIdentity, policy DiscoveryPolicy, greetings *Greetings) ([]DiscoveredCartridge, error) {
	return discoverWithin(cartridgesRoot, identity, policy, greetings, CartridgeStartTimeout)
}

// discoveredTogether is how many cartridges are hashed, and how many greeted,
// at the same time.
const discoveredTogether = 8

// scannedCartridge is a cartridge the scan came to, with what its folder says
// of it.
type scannedCartridge struct {
	found FoundCartridge
	// fault is what is wrong with it on disk; nil when nothing is, and then
	// cartridge is its cartridge.json, and recorded a bundled one's record in
	// its build's signed bundle manifest.
	fault     *CartridgeAttachmentError
	cartridge *CartridgeJson
	recorded  *BundledCartridge
	// installation is what the folder held when its cartridge.json was read.
	installation installation
	// onDisk is the hash its folder had when it was last read. It is another than
	// found's where the cartridge has written beside itself since it was decided.
	onDisk string
}

// installation is one installation of a cartridge: its version folder, and what its
// cartridge.json and the program it is started as are there, which files they are and
// as they were left. An installation that lands in the folder writes others, and is
// another; what a cartridge writes beside itself changes its bytes, and not which
// installation it is.
type installation struct {
	dir             string
	record, program os.FileInfo
}

// installationOf is the installation a version folder holds now, of a cartridge
// started as entry. Without its record or its program it is none (is).
func installationOf(versionDir, entry string) installation {
	return installation{versionDir, fileAt(filepath.Join(versionDir, "cartridge.json")), fileAt(entry)}
}

// is reports whether both are the one installation: the same files, untouched, in
// the same folder.
func (i installation) is(other installation) bool {
	return i.dir == other.dir && sameFile(i.record, other.record) && sameFile(i.program, other.program)
}

// sameFile reports whether both are the one file, untouched.
func sameFile(a, b os.FileInfo) bool {
	return a != nil && b != nil && os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

// fileAt is the file at a path; nil when there is none.
func fileAt(path string) os.FileInfo {
	file, err := os.Stat(path)
	if err != nil {
		return nil
	}
	// On Windows which file it is is read when it is first compared: that is now.
	os.SameFile(file, file)
	return file
}

func (f *FoundCartridge) address() CartridgeAddress {
	return CartridgeAddress{RegistryURL: f.RegistryURL, Channel: f.Channel, Id: f.Id, Version: f.Version, Sha256: f.Sha256}
}

// together does work for each of count items, discoveredTogether at a time, and
// returns when all are done.
func together(count int, work func(at int)) {
	places := make(chan struct{}, discoveredTogether)
	var going sync.WaitGroup
	for at := 0; at < count; at++ {
		going.Add(1)
		go func(at int) {
			defer going.Done()
			places <- struct{}{}
			defer func() { <-places }()
			work(at)
		}(at)
	}
	going.Wait()
}

// discoverWithin is DiscoverCartridges, waiting limit for the greetings, all of
// them together.
func discoverWithin(cartridgesRoot string, identity *DiscoveryIdentity, policy DiscoveryPolicy, greetings *Greetings, limit time.Duration) ([]DiscoveredCartridge, error) {
	greeter := newGreeter(greetings, limit)
	// The first of them have all of the limit, and end a moment after it when
	// they say nothing.
	waited := time.NewTimer(limit + 2*stderrDrainGrace)
	defer waited.Stop()
	for {
		look, err := lookAtCartridges(cartridgesRoot, identity)
		if err != nil {
			return nil, err
		}
		look.readOthers(greetings)
		look.retainGreetings(nil, greetings)
		awaiting := look.awaitGreeting(policy, greetings)
		ended := make(chan greetingEnd, len(awaiting))
		// This is one answer, by what the policy says as it begins.
		all := func(*scannedCartridge) bool { return true }
		greeter.greet(awaiting, all, func(end greetingEnd) {
			greeter.release(end.installation)
			ended <- end
		})
		replaced, over := false, false
		for waiting := len(awaiting); waiting > 0 && !over; waiting-- {
			select {
			case end := <-ended:
				replaced = replaced || end.replaced
				look.greeted(end)
			case <-waited.C:
				over = true
			}
		}
		if !replaced || over {
			return look.stands(policy, greetings), nil
		}
	}
}

// greetingEnd is what the end of a cartridge's greeting came to for its folder.
type greetingEnd struct {
	installation
	// now is the hash the folder has: a cartridge may write beside itself as it
	// greets.
	now string
	// replaced is that another installation has landed in the folder by now, of
	// which the greeting says nothing.
	replaced bool
}

// greeted has the look know an installation that has greeted by the hash its folder
// has now, whatever bytes the look read there.
func (l *cartridgeLook) greeted(end greetingEnd) {
	if end.replaced {
		return
	}
	for at := range l.scanned {
		if l.scanned[at].installation.is(end.installation) {
			l.scanned[at].found.Sha256, l.scanned[at].onDisk = end.now, end.now
		}
	}
}

// greeter greets cartridges beside everything else, discoveredTogether at most at
// a time: no installation twice at once, whatever bytes it has by then, and the same
// bytes in two folders, started the same way, once.
type greeter struct {
	greetings *Greetings
	limit     time.Duration
	places    chan struct{}
	mu        sync.Mutex
	underWay  []greetingUnderWay
}

type greetingUnderWay struct {
	installation
	as greetingKey
}

func newGreeter(greetings *Greetings, limit time.Duration) *greeter {
	return &greeter{greetings: greetings, limit: limit, places: make(chan struct{}, discoveredTogether)}
}

// greet has each of these cartridges greeted that is not under way already, and
// calls ended as each greeting has ended and is kept, which is to release it. It
// waits for none. One is asked about again when a place is free for it: where
// awaited says that it waits no more, and has released it, it is not started.
func (g *greeter) greet(awaiting []scannedCartridge, awaited func(*scannedCartridge) bool, ended func(greetingEnd)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, cartridge := range awaiting {
		if g.goesOnLocked(&cartridge) {
			continue
		}
		g.underWay = append(g.underWay, greetingUnderWay{cartridge.installation, cartridge.greetsAs()})
		go func() {
			g.places <- struct{}{}
			if !awaited(&cartridge) {
				<-g.places
				return
			}
			end := greetCartridge(&cartridge, g.greetings, g.limit)
			<-g.places
			ended(end)
		}()
	}
}

// goesOnLocked reports whether the installation is being greeted, or another folder
// with the same bytes is. An installation that landed in the folder of one that is
// being greeted waits for nothing. Caller holds g.mu.
func (g *greeter) goesOnLocked(cartridge *scannedCartridge) bool {
	for _, each := range g.underWay {
		if each.is(cartridge.installation) || (each.dir != cartridge.found.VersionDir && each.as == cartridge.greetsAs()) {
			return true
		}
	}
	return false
}

// release ends the greeting of an installation, or its wait for one: it may be
// greeted again. Whoever decides by its end releases it in the same step, so that nobody finds it neither
// under way nor decided.
func (g *greeter) release(ended installation) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for at, each := range g.underWay {
		if each.is(ended) {
			g.underWay = append(g.underWay[:at], g.underWay[at+1:]...)
			return
		}
	}
}

// cartridgeLook is what a look at the folder of installed cartridges found, in
// the order of their folders.
type cartridgeLook struct {
	scanned []scannedCartridge
	// originals is, for each, the folder of the installed cartridge it is a copy
	// of, or empty.
	originals []string
	// others are the version folders a host takes no cartridge from, another
	// version of theirs being taken.
	others []string
	// otherHashes are theirs; nil when readOthers needed none.
	otherHashes []string
	// read are the hashes of the folders holds has read, by folder.
	read map[string]string
}

// carryOver has the installations that the host's picture before had, and that had
// greeted, keep the hash they were decided under, where their folders have other bytes by now: what a
// cartridge writes beside itself as it serves, a cache or a log, makes no other
// cartridge of it. What it said is kept for the bytes it has now as well, so that the
// host knows it when it starts again. A bundled one is no part of this: its hash is
// the one its build recorded, and it is held to it. One that did not greet is not
// carried over, and is tried again with its other bytes.
func (l *cartridgeLook) carryOver(before []DiscoveredCartridge, greetings *Greetings) {
	for at := range l.scanned {
		now := &l.scanned[at]
		if now.fault != nil || now.recorded != nil {
			continue
		}
		for _, was := range before {
			if !now.installation.is(was.installation) || now.onDisk == was.Sha256 {
				continue
			}
			said := greetings.of(was.greetedAs)
			if said == nil || said.failed != nil {
				continue
			}
			if as := now.greetsAs(); greetings.of(as) == nil {
				greetings.keep(as, *said)
			}
			now.found.Sha256 = was.Sha256
		}
	}
	// A copy is one of the bytes that the one in its own folder is known by.
	l.originals = originalsOf(l.scanned)
}

// readOthers reads the versions that are not taken, when a greeting is kept that may
// be of one of them. Folders are read here, so no lock is held.
func (l *cartridgeLook) readOthers(greetings *Greetings) {
	if greetings.within(l.installed()) {
		return
	}
	l.otherHashes = make([]string, len(l.others))
	together(len(l.others), func(at int) {
		// One that cannot be read has no greeting to keep.
		l.otherHashes[at], _ = HashCartridgeDirectory(l.others[at])
	})
}

// retainGreetings drops the greetings of bytes that no installed version has, and
// none that stood before, once readOthers has found that there may be some, and the
// look knows what has greeted since it read the folders.
func (l *cartridgeLook) retainGreetings(before []DiscoveredCartridge, greetings *Greetings) {
	if l.otherHashes == nil {
		return
	}
	installed := l.installed()
	for _, hash := range l.otherHashes {
		installed[hash] = struct{}{}
	}
	for _, was := range before {
		installed[was.Sha256] = struct{}{}
	}
	if !greetings.within(installed) {
		greetings.Retain(installed)
	}
}

// installed is the hashes of the versions that are taken, those they were decided
// under and those their folders have.
func (l *cartridgeLook) installed() map[string]struct{} {
	installed := make(map[string]struct{})
	for at := range l.scanned {
		installed[l.scanned[at].found.Sha256] = struct{}{}
		installed[l.scanned[at].onDisk] = struct{}{}
	}
	return installed
}

// lookAtCartridges looks at the folder, starting no cartridge.
func lookAtCartridges(cartridgesRoot string, identity *DiscoveryIdentity) (*cartridgeLook, error) {
	look, err := scanCartridges(cartridgesRoot, identity)
	if err != nil {
		return nil, err
	}
	scanned := look.scanned

	// Each one's hash, which is part of what it is. A bundled cartridge's is the
	// one its build recorded.
	together(len(scanned), func(at int) {
		found := &scanned[at]
		found.found.ArrivedUnixSeconds = arrived(found.found.VersionDir)
		if found.recorded != nil {
			found.found.Sha256 = found.recorded.SHA256
			return
		}
		hash, err := HashCartridgeDirectory(found.found.VersionDir)
		switch {
		case err == nil:
			found.found.Sha256, found.onDisk = hash, hash
		case found.fault == nil:
			fmt.Fprintf(os.Stderr, "cartridge directory cannot be hashed — surfacing as incompatible: %s: %v\n", found.found.VersionDir, err)
			found.fault = attachmentErrorNow(CartridgeAttachmentErrorKindEntryPointMissing,
				fmt.Sprintf("Cartridge directory not hashable at '%s': %v", found.found.VersionDir, err))
		}
	})
	look.originals = originalsOf(scanned)
	return look, nil
}

// stands is where each cartridge of the look stands, by what policy says now and
// what each said when it greeted.
func (l *cartridgeLook) stands(policy DiscoveryPolicy, greetings *Greetings) []DiscoveredCartridge {
	roster := make([]DiscoveredCartridge, len(l.scanned))
	for at := range l.scanned {
		roster[at] = decideStanding(&l.scanned[at], l.originals[at], policy, greetings)
	}
	refuseTwinsFound(roster)
	return roster
}

// awaitGreeting is the cartridges of the look that are held back for their
// greeting alone: one of each that greet alike.
func (l *cartridgeLook) awaitGreeting(policy DiscoveryPolicy, greetings *Greetings) []scannedCartridge {
	var awaiting []scannedCartridge
	known := make(map[greetingKey]struct{})
	for at := range l.scanned {
		scanned := &l.scanned[at]
		if !awaitsGreeting(decideStanding(scanned, l.originals[at], policy, greetings).standing) {
			continue
		}
		if _, twice := known[scanned.greetsAs()]; !twice {
			known[scanned.greetsAs()] = struct{}{}
			awaiting = append(awaiting, *scanned)
		}
	}
	return awaiting
}

// awaitsGreeting reports whether a cartridge is held back because it has not
// greeted yet.
func awaitsGreeting(standing model.Standing) bool {
	held, heldBack := standing.(model.StandingHeldBack)
	if !heldBack {
		return false
	}
	_, greeting := held.Awaits.(model.HeldForGreeting)
	return greeting
}

// greetsAs is what the greeting of a cartridge whose cartridge.json reads is kept
// under.
func (s *scannedCartridge) greetsAs() greetingKey {
	return greetingKey{sha256: s.found.Sha256, entry: s.cartridge.Entry, interpreter: s.cartridge.Interpreter}
}

// decideStanding is where a cartridge stands, by what is on disk, what policy
// says and what it said when it greeted, decided by the proved model
// (CapDAG.Registry.Standing.standingOf). original is the folder of the installed
// cartridge this one is a copy of, or empty.
func decideStanding(scanned *scannedCartridge, original string, policy DiscoveryPolicy, greetings *Greetings) DiscoveredCartridge {
	found := &scanned.found

	// Everything asked is asked here, and the model says what decides.
	copied := policy.CopyOfOwn(found)
	if copied == nil && original != "" {
		message := fmt.Sprintf("%s %s is installed in %s, and there is a copy of it in %s. Remove the copy.",
			found.Id, found.Version, original, found.VersionDir)
		copied = &message
	}
	var entryPoint string
	var quarantined *string
	var said *keptGreeting
	var as greetingKey
	if scanned.fault == nil {
		entryPoint = scanned.cartridge.ResolveEntryPoint(found.VersionDir)
		quarantined = policy.Quarantined(found, entryPoint)
		if scanned.recorded != nil {
			said = &keptGreeting{capGroups: scanned.recorded.CapGroups}
		} else {
			as = scanned.greetsAs()
			said = greetings.of(as)
		}
	}
	disabled := policy.Disabled(found)
	listing := policy.Listing(found)

	facts := model.CartridgeFacts{
		Copy:        copied != nil,
		Faulty:      scanned.fault != nil,
		Quarantined: quarantined != nil,
		Disabled:    disabled != nil,
	}
	switch listing.kind {
	case listingListed:
		facts.Voucher = model.CartridgeVoucherRegistry{Held: lungo.Some[model.RegistryListing](model.RegistryListingListed{})}
	case listingNotListed:
		facts.Voucher = model.CartridgeVoucherRegistry{Held: lungo.Some[model.RegistryListing](model.RegistryListingNotListed{})}
	default:
		facts.Voucher = model.CartridgeVoucherRegistry{Held: lungo.None[model.RegistryListing]()}
	}
	switch {
	case said == nil:
		facts.Greeting = model.CartridgeGreetingNotYet{}
	case said.failed != nil:
		facts.Greeting = model.CartridgeGreetingFailed{}
	default:
		facts.Greeting = model.CartridgeGreetingGreeted{}
	}

	stands := DiscoveredCartridge{
		Kind:         DiscoveredCartridgeIncompatible,
		VersionDir:   found.VersionDir,
		Id:           found.Id,
		Channel:      found.Channel,
		RegistryURL:  found.RegistryURL,
		Version:      found.Version,
		Sha256:       found.Sha256,
		installation: scanned.installation,
		greetedAs:    as,
		standing:     decided(model.StandingOf(facts)),
	}
	switch standing := stands.standing.(type) {
	case model.StandingAttached:
		stands.Kind = DiscoveredCartridgeDirectory
		stands.EntryPoint = entryPoint
		stands.Interpreter = scanned.cartridge.Interpreter
		stands.CapGroups = said.capGroups
		stands.Bundled = scanned.recorded != nil
		return stands
	case model.StandingHeldBack:
		switch standing.Awaits.(type) {
		case model.HeldForRegistry:
			stands.Error = attachmentErrorNow(CartridgeAttachmentErrorKindRegistryUnverified, listing.message)
		case model.HeldForGreeting:
			stands.Error = attachmentErrorNow(CartridgeAttachmentErrorKindAwaitsGreeting,
				"It is being started for the first time, to see what it can do.")
		}
	case model.StandingRefused:
		switch standing.Why.(type) {
		case model.RefusedForCopy:
			stands.Error = attachmentErrorNow(CartridgeAttachmentErrorKindDuplicate, *copied)
		case model.RefusedForFaulty:
			stands.Error = scanned.fault
		case model.RefusedForQuarantined:
			stands.Error = attachmentErrorNow(CartridgeAttachmentErrorKindQuarantined, *quarantined)
		case model.RefusedForDisabled:
			stands.Error = attachmentErrorNow(CartridgeAttachmentErrorKindDisabled, *disabled)
		case model.RefusedForNotListed:
			stands.Error = attachmentErrorNow(CartridgeAttachmentErrorKindNotListed, listing.message)
		case model.RefusedForNoGreeting:
			stands.Error = said.failed
		}
	}
	if stands.Error == nil {
		panic(fmt.Sprintf("BUG: a cartridge stands as %#v, and nothing says why", stands.standing))
	}
	if said != nil && said.failed == nil {
		stands.DeclaredCaps = capURNsFromGroups(said.capGroups)
	} else {
		stands.DeclaredCaps = greetings.declared(found.Sha256)
	}
	return stands
}

// attachmentErrorNow is an attachment error of now.
func attachmentErrorNow(kind CartridgeAttachmentErrorKind, message string) *CartridgeAttachmentError {
	return (&Refusal{Kind: kind, Message: message}).At(unixSecondsNow())
}

// originalsOf gives, for each cartridge the scan came to, the folder of the
// installed one it is a copy of, or empty: one of the same full identity, which
// stands in the folder of its name ({id}/{version}/) where this one does not.
func originalsOf(scanned []scannedCartridge) []string {
	inItsOwnFolder := func(found *FoundCartridge) bool {
		return strings.EqualFold(filepath.Base(filepath.Dir(found.VersionDir)), found.Id)
	}
	placed := make(map[string]string)
	for i := range scanned {
		if found := &scanned[i].found; found.Sha256 != "" && inItsOwnFolder(found) {
			identity := found.address().String()
			if _, taken := placed[identity]; !taken {
				placed[identity] = found.VersionDir
			}
		}
	}
	originals := make([]string, len(scanned))
	for i := range scanned {
		if found := &scanned[i].found; found.Sha256 != "" && !inItsOwnFolder(found) {
			originals[i] = placed[found.address().String()]
		}
	}
	return originals
}

// twin is a cartridge that shares its full identity with another: its place in
// the list asked about, and what it is refused with.
type twin struct {
	at      int
	message string
}

// twinsAmong gives, of cartridges by their full identities, those that share
// theirs with another (CapDAG.Registry.Standing.twinsOf). place says where the
// one at an index is.
//
// A call is addressed to a cartridge by its identity, so two of one identity
// cannot be addressed apart, and neither is attached.
func twinsAmong(cartridges []CartridgeAddress, place func(at int) string) []twin {
	identities := make([]string, len(cartridges))
	for i, cartridge := range cartridges {
		identities[i] = cartridge.String()
	}
	places := make(map[string][]string)
	var at []int
	for _, found := range decided(model.TwinsOf(identities)) {
		i := int(count(found))
		at = append(at, i)
		places[identities[i]] = append(places[identities[i]], place(i))
	}
	twins := make([]twin, len(at))
	for n, i := range at {
		where := places[identities[i]]
		twins[n] = twin{i, fmt.Sprintf(
			"cartridge %s is on this host %d times (%s): a call is addressed to a cartridge by its identity, so none of them is attached; remove all but one",
			identities[i], len(where), strings.Join(where, ", "))}
	}
	return twins
}

// refuseTwinsFound refuses the twins among what a discovery attaches.
func refuseTwinsFound(roster []DiscoveredCartridge) {
	var attached []int
	var addresses []CartridgeAddress
	for at, found := range roster {
		if found.Kind == DiscoveredCartridgeDirectory {
			attached = append(attached, at)
			addresses = append(addresses, CartridgeAddress{
				RegistryURL: found.RegistryURL, Channel: found.Channel, Id: found.Id, Version: found.Version, Sha256: found.Sha256,
			})
		}
	}
	for _, twin := range twinsAmong(addresses, func(i int) string { return roster[attached[i]].VersionDir }) {
		found := &roster[attached[twin.at]]
		*found = DiscoveredCartridge{
			Kind:         DiscoveredCartridgeIncompatible,
			VersionDir:   found.VersionDir,
			Id:           found.Id,
			Channel:      found.Channel,
			RegistryURL:  found.RegistryURL,
			Version:      found.Version,
			Sha256:       found.Sha256,
			DeclaredCaps: capURNsFromGroups(found.CapGroups),
			Error:        attachmentErrorNow(CartridgeAttachmentErrorKindDuplicate, twin.message),
		}
	}
}

// scanCartridges reads the tree of installed cartridges, starting none.
func scanCartridges(cartridgesRoot string, identity *DiscoveryIdentity) (*cartridgeLook, error) {
	look := &cartridgeLook{}

	info, err := os.Stat(cartridgesRoot)
	if err != nil || !info.IsDir() {
		return look, nil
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
		if err := scanChannelRoot(scanRoot, slugDir, folder, folderErr, identity, look); err != nil {
			return nil, err
		}
	}

	return look, nil
}

// recordedVersions is a cartridge's version directories without those that hold
// no cartridge.json, which are no installed versions: an installer may be
// writing one, and the version that works goes on working. Where none holds one,
// all of them, for the cartridge to be refused and not left out.
func recordedVersions(versionDirs []string) []string {
	var recorded []string
	for _, dir := range versionDirs {
		if _, err := os.Stat(filepath.Join(dir, "cartridge.json")); !errors.Is(err, os.ErrNotExist) {
			recorded = append(recorded, dir)
		}
	}
	if len(recorded) == 0 {
		return versionDirs
	}
	return recorded
}

// scanChannelRoot scans one {slug}/{channel}/ root: classify each cartridge name
// directory's newest version against the host identity and the registry folder
// it sits under. folder is that folder, opened through the charter stored in
// it, or folderErr why it could not be — passed through so the charter rule is
// enforced per cartridge. Appends what it finds to look.
func scanChannelRoot(scanRoot, slugDir string, folder RegistryFolder, folderErr error, identity *DiscoveryIdentity, look *cartridgeLook) error {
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

		versionDirs = recordedVersions(versionDirs)
		versionDir := NewestVersionDir(versionDirs)
		if folderErr == nil && folder.Charter != nil {
			versionDir = HeldVersionDir(versionDirs, folder, identity.FabricManifestVersion)
		}

		for _, dir := range versionDirs {
			if dir != versionDir {
				look.others = append(look.others, dir)
			}
		}

		pathDerivedName := filepath.Base(nameDir)
		pathDerivedVersion := filepath.Base(versionDir)

		// A folder with no charter that reads makes every cartridge in it
		// misplaced, for the charter's reason.
		if folderErr != nil {
			fmt.Fprintf(os.Stderr, "registry folder %s has no charter that reads (%s) — surfacing as incompatible: %v\n", slugDir, versionDir, folderErr)
			look.scanned = append(look.scanned, scannedCartridge{
				found: FoundCartridge{VersionDir: versionDir, Id: pathDerivedName, Channel: identity.Channel, Version: pathDerivedVersion},
				fault: attachmentErrorNow(CartridgeAttachmentErrorKindMisplaced,
					fmt.Sprintf("the registry folder %s has no charter that reads: %v", slugDir, folderErr)),
			})
			continue
		}
		// ReadCartridgeJsonFromDir enforces the charter rule against the
		// folder the cartridge ACTUALLY sits in: its declared registry_url
		// must be the folder's anchor. A non-null registry_url under dev/, or
		// another registry's anchor, fails here as misplaced.
		record := fileAt(filepath.Join(versionDir, "cartridge.json"))
		cj, err := ReadCartridgeJsonFromDir(versionDir, folder)
		if err != nil {
			// A folder mismatch is a bad INSTALL CONTEXT, distinct from an
			// unreadable/garbage cartridge.json (ManifestInvalid). Both are
			// surfaced + logged, never hosted.
			kind := CartridgeAttachmentErrorKindManifestInvalid
			message := fmt.Sprintf("cartridge.json failed to load in the registry folder '%s': %v", folder.Slug(), err)
			var cje *CartridgeJsonError
			if errors.As(err, &cje) {
				switch cje.Kind {
				case CartridgeJsonErrorRegistryFolderMismatch:
					kind = CartridgeAttachmentErrorKindMisplaced
				case CartridgeJsonErrorNotFound:
					message = fmt.Sprintf("The record of %s %s is missing: there is no cartridge.json in %s. Install it again.",
						pathDerivedName, pathDerivedVersion, versionDir)
				}
			}
			fmt.Fprintf(os.Stderr, "cartridge.json invalid or mis-placed in the registry folder %q (%s) — surfacing as incompatible: %v\n", folder.Slug(), versionDir, err)
			look.scanned = append(look.scanned, scannedCartridge{
				found: FoundCartridge{VersionDir: versionDir, Id: pathDerivedName, Channel: identity.Channel, RegistryURL: folder.Anchor(), Version: pathDerivedVersion},
				fault: attachmentErrorNow(kind, message),
			})
			continue
		}

		recorded, refused := CartridgeAdmission(cj, identity.AttachTerms())
		if !strings.EqualFold(pathDerivedName, cj.Name) || pathDerivedVersion != cj.Version {
			refused = &Refusal{
				Kind: CartridgeAttachmentErrorKindMisplaced,
				Message: fmt.Sprintf("The folder %s is not where %s %s belongs: its cartridge.json says %s %s, which is installed in %s.",
					versionDir, cj.Name, cj.Version, cj.Name, cj.Version, filepath.Join(cj.Name, cj.Version)),
			}
		}
		found := scannedCartridge{
			found:        FoundCartridge{VersionDir: versionDir, Id: cj.Name, Channel: CartridgeChannel(cj.Channel), RegistryURL: cj.RegistryURL, Version: cj.Version},
			cartridge:    cj,
			recorded:     recorded,
			installation: installation{versionDir, record, fileAt(cj.ResolveEntryPoint(versionDir))},
		}
		if refused != nil {
			fmt.Fprintf(os.Stderr, "cartridge refused — surfacing as incompatible: %s %s: %s\n", cj.Name, cj.Version, refused.Message)
			found.fault = refused.At(unixSecondsNow())
		}
		look.scanned = append(look.scanned, found)
	}

	return nil
}

// greetCartridge starts a cartridge for what it can do, and keeps what it said, or
// why it did not greet, for the bytes its folder has by then: a cartridge may write
// beside itself, a cache or a log, and would else be another one at the next look,
// to be greeted again for ever. Of an installation that landed meanwhile it says
// nothing, and nothing is kept.
func greetCartridge(scanned *scannedCartridge, greetings *Greetings, limit time.Duration) greetingEnd {
	found := &scanned.found
	said := keptGreeting{}
	var err error
	entryPoint := scanned.cartridge.ResolveEntryPoint(found.VersionDir)
	said.capGroups, err = probeWithin(entryPoint, scanned.cartridge.Interpreter, limit)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to probe cartridge entry point — surfacing as incompatible: %s: %v\n", found.VersionDir, err)
		said = keptGreeting{failed: attachmentErrorNow(CartridgeAttachmentErrorKindHandshakeFailed, err.Error())}
	}
	end := greetingEnd{installation: scanned.installation}
	// The record is looked at after the bytes, so that an installation that lands
	// while they are read is seen.
	end.now, err = HashCartridgeDirectory(found.VersionDir)
	if err != nil || !end.is(installationOf(found.VersionDir, entryPoint)) {
		end.replaced = true
		return end
	}
	key := scanned.greetsAs()
	key.sha256 = end.now
	greetings.keep(key, said)
	return end
}
