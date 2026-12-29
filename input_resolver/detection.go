// Package input_resolver provides types for resolving user-specified input paths.
package input_resolver

// What a file is: the one detection every host runs.
//
// A file's extension names the file media types the fabric declares for it
// (its candidates: every definition in the pinned manifest that carries the
// `ext=` file-type tag and lists the extension, in the structural order of
// their URNs, fabric.FabricRegistry.FileMediaForExtension). Each candidate is
// the kind a file may be, read complete: a key it does not name the file does
// not have. Its content decides between them, by the proved model
// (capdag/formal/CapDAG/Detect.lean, generated into package formal):
//
//   - a candidate whose definition declares validation rules the content fails
//     never stands;
//   - a candidate under a cartridge's content-inspection adapter stands only if
//     a consulted cartridge claims the file as it, or as a kind inside it (the
//     adapter speaks for its whole domain);
//   - any other candidate stands if the content met rules it declares, or if it
//     is a base of the extension that no proven candidate is disjoint from: the
//     extension presumes it, and what the bytes prove (rules met, or a
//     cartridge's claim) outweighs that presumption.
//
// A file two of whose standing candidates no file can be at once is refused,
// naming both (InputErrTwoKinds): either nothing in its bytes proves either, or
// its bytes prove both. What stands is refined by the value adapters; each line
// of refinement then keeps only its most specific member. A `list` tag stays:
// it says what the content is (a CSV file is a list of records), never how many
// values are in transit, which is the planner's IsSequence. What is left is
// what the file is; more than one is a genuine alternative a host may offer.
// PrimaryMedia picks the one a host that cannot ask uses, of what detection
// settled.
//
// Without the bytes (a source named by its extension, a host with no file in
// hand) a file is one of the kinds its extension names, and so the least type
// that holds them all, their join (ExtensionType); an extension whose join has
// a shape that is no file type names no source and is refused, naming its
// kinds (InputErrNamesNoSource).
//
// What this file does itself is the I/O the model is handed: reading the
// content, evaluating each definition's rules against it, and asking the
// cartridges.
//
// Matches Rust: capdag::input_resolver::detection

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/machinefabric/capdag-go/fabric"
	model "github.com/machinefabric/capdag-go/formal"
	"github.com/machinefabric/capdag-go/media"
	"github.com/machinefabric/capdag-go/urn"
	taggedformal "github.com/machinefabric/tagged-urn-go/formal"
)

// fileMediaCandidate is one file media type a file's extension names, with
// the validation rules its definition declares.
type fileMediaCandidate struct {
	urn        *urn.MediaUrn
	validation *media.MediaValidation
}

// adapterVerdict is the cartridges whose content-inspection adapters cover
// some of a file's candidates, and what each of them claims the file is.
type adapterVerdict struct {
	// owners are the adapter URNs of every cartridge consulted.
	owners []*urn.MediaUrn
	// claimed is every media URN a consulted cartridge claimed the file as.
	claimed []*urn.MediaUrn
}

// AdapterSource is where a host's content-inspection adapters come from: which
// cartridges to consult for a file whose candidates these are.
type AdapterSource interface {
	AdaptersFor(candidates []*urn.MediaUrn) []AdapterMatch
}

// NoAdapters is a host with no content-inspection adapters.
type NoAdapters struct{}

// AdaptersFor is no adapter, whatever the candidates.
func (NoAdapters) AdaptersFor(_ []*urn.MediaUrn) []AdapterMatch {
	return nil
}

// NoInvoker is a host that asks no cartridge: it has none to ask. It is only
// ever paired with NoAdapters, so it is never asked; being asked is a defect
// of the host and panics naming the cartridge.
type NoInvoker struct{}

// InvokeAdapterSelection panics: a host with no adapters asks no cartridge.
func (NoInvoker) InvokeAdapterSelection(_ context.Context, cartridgeID, _ string) ([]string, error) {
	panic(fmt.Sprintf("a host with no adapters was asked to consult cartridge '%s'", cartridgeID))
}

// FileMedia is what a file is.
type FileMedia struct {
	Path      string
	SizeBytes uint64
	// Extension is the file's extension, lowercased.
	Extension string
	// Candidates is every file media type the fabric declares for the
	// extension.
	Candidates []string
	// Media is what the file is: one entry, or several genuine alternatives, in
	// the candidates' order.
	Media []string
}

// Primary is the one media a host that cannot ask labels the file with: the
// primary of what detection settled (PrimaryMedia).
func (f *FileMedia) Primary() string {
	primary, ok, err := PrimaryMedia(f.Media)
	if err != nil {
		panic(fmt.Sprintf("every media of a FileMedia is a media URN it parsed: %v", err))
	}
	if !ok {
		panic("a FileMedia always holds at least one media")
	}
	return primary
}

// decided is the model's answer, or a panic: a call into the generated program
// fails only when the runtime does, never on a URN this package parsed.
func decided[T any](answer T, err error) T {
	if err != nil {
		panic(fmt.Sprintf("input_resolver: the model could not decide: %v", err))
	}
	return answer
}

// formalOf is the URNs as the model takes them.
func formalOf(urns []*urn.MediaUrn) []taggedformal.Wf {
	out := make([]taggedformal.Wf, 0, len(urns))
	for _, u := range urns {
		out = append(out, u.Formal())
	}
	return out
}

// content is what detection reads of a file: its first bytes, at most
// MaxContentInspectionBytes, and whether they are the whole file rather than
// the window read of a longer one.
type content struct {
	bytes []byte
	whole bool
}

// wholeContent is content that is the whole of what it was read from.
func wholeContent(bytes []byte) content {
	return content{bytes: bytes, whole: true}
}

// text is the bytes as UTF-8 text, decoded as a stream: a character the window
// of a longer file divides at its end is the window's, not the encoding's, and
// is left out. ok is false when the bytes are no UTF-8.
func (c content) text() (text string, ok bool) {
	b := c.bytes
	if !c.whole {
		// Leave out a character the window cuts at its end: at most the last
		// three bytes, when they begin a sequence that is not yet complete.
		for back := 1; back <= 3 && back <= len(b); back++ {
			lead := b[len(b)-back]
			if utf8.RuneStart(lead) {
				if !utf8.FullRune(b[len(b)-back:]) {
					b = b[:len(b)-back]
				}
				break
			}
		}
	}
	if !utf8.Valid(b) {
		return "", false
	}
	return string(b), true
}

// meets reports whether the content meets the rules. An invalid pattern is a
// defect of the definition and an error naming it.
func meets(read content, u *urn.MediaUrn, rules *media.MediaValidation) (bool, error) {
	text, isText := read.text()
	data := read.bytes
	if rules.Signature != nil {
		held, err := rules.Signature.HeldBy(data)
		if err != nil {
			return false, fmt.Errorf("the media definition '%s' declares an invalid signature: %v", u.String(), err)
		}
		if !held {
			return false, nil
		}
	}
	if rules.Pattern != nil {
		re, err := regexp.Compile(*rules.Pattern)
		if err != nil {
			return false, fmt.Errorf("the media definition '%s' declares an invalid validation pattern '%s': %v",
				u.String(), *rules.Pattern, err)
		}
		if !isText || !re.MatchString(text) {
			return false, nil
		}
	}
	if rules.MinLength != nil && len(data) < *rules.MinLength {
		return false, nil
	}
	if rules.MaxLength != nil && len(data) > *rules.MaxLength {
		return false, nil
	}
	if rules.AllowedValues != nil {
		if !isText {
			return false, nil
		}
		trimmed := strings.TrimSpace(text)
		allowed := false
		for _, v := range rules.AllowedValues {
			if v == trimmed {
				allowed = true
				break
			}
		}
		if !allowed {
			return false, nil
		}
	}
	if rules.Min != nil || rules.Max != nil {
		if !isText {
			return false, nil
		}
		value, err := strconv.ParseFloat(strings.TrimSpace(text), 64)
		if err != nil {
			return false, nil
		}
		if (rules.Min != nil && value < *rules.Min) || (rules.Max != nil && value > *rules.Max) {
			return false, nil
		}
	}
	return true, nil
}

// declaresRules reports whether a definition's validation declares any rule.
func declaresRules(rules *media.MediaValidation) bool {
	return rules != nil && (rules.Pattern != nil ||
		rules.MinLength != nil ||
		rules.MaxLength != nil ||
		rules.AllowedValues != nil ||
		rules.Min != nil ||
		rules.Max != nil ||
		rules.Signature != nil)
}

// rulesVerdict is what a candidate's rules say of the content, as the model
// takes it. A kind that says its encoding is UTF-8 (enc=utf8) is refuted by
// bytes that are no UTF-8, whatever rules it declares: what a kind says of its
// encoding, its bytes show. That check refutes and never proves.
func rulesVerdict(read content, c fileMediaCandidate) (model.Rules, error) {
	if enc, ok := c.urn.ExactValue("enc"); ok && enc == "utf8" {
		if _, isText := read.text(); !isText {
			return model.RulesUnmet{}, nil
		}
	}
	if !declaresRules(c.validation) {
		return model.RulesUnruled{}, nil
	}
	met, err := meets(read, c.urn, c.validation)
	if err != nil {
		return nil, err
	}
	if met {
		return model.RulesMet{}, nil
	}
	return model.RulesUnmet{}, nil
}

// twoKinds is two standing candidates no file is both, for which detection
// refuses a file: both unproven, or both proven by its bytes.
type twoKinds struct {
	first, second *urn.MediaUrn
	proven        bool
}

// survivingCandidates is the candidates that stand (the rule above, decided by
// the model's Stands), in the candidates' order, unless two of them are
// disjoint (the model's Refusal), which it gives instead. An invalid validation
// pattern is an error naming its definition.
func survivingCandidates(read content, candidates []fileMediaCandidate, verdict adapterVerdict) ([]*urn.MediaUrn, *twoKinds, error) {
	modelled := make([]model.Candidate, 0, len(candidates))
	for _, c := range candidates {
		rules, err := rulesVerdict(read, c)
		if err != nil {
			return nil, nil, err
		}
		modelled = append(modelled, model.Candidate{Urn: c.urn.Formal(), Rules: rules})
	}
	owners := formalOf(verdict.owners)
	claims := formalOf(verdict.claimed)
	if refusal := decided(model.Refusal(modelled, owners, claims)); refusal.Valid {
		i, j := position(refusal.Value.First, len(candidates)), position(refusal.Value.Second, len(candidates))
		return nil, &twoKinds{
			first:  candidates[i].urn,
			second: candidates[j].urn,
			proven: decided(model.Proven(owners, claims, modelled[i])),
		}, nil
	}
	survivors := make([]*urn.MediaUrn, 0, len(candidates))
	for i, c := range candidates {
		if decided(model.DetectStands(modelled, owners, claims, modelled[i])) {
			survivors = append(survivors, c.urn)
		}
	}
	return survivors, nil, nil
}

// standingKinds is the candidates that stand with no rules read and no
// cartridge asked: the kinds a file of the extension may be.
func standingKinds(candidates []fileMediaCandidate) []*urn.MediaUrn {
	modelled := make([]model.Candidate, 0, len(candidates))
	for _, c := range candidates {
		modelled = append(modelled, model.Candidate{Urn: c.urn.Formal(), Rules: model.RulesUnruled{}})
	}
	kinds := make([]*urn.MediaUrn, 0, len(candidates))
	for i, c := range candidates {
		if decided(model.DetectStands(modelled, nil, nil, modelled[i])) {
			kinds = append(kinds, c.urn)
		}
	}
	return kinds
}

// position is a position the model named in a list of n.
func position(n *big.Int, length int) int {
	if !n.IsUint64() || n.Uint64() >= uint64(length) {
		panic(fmt.Sprintf("the model named position %s of a list of %d", n.String(), length))
	}
	return int(n.Uint64())
}

// settle refines what stands through the value adapters and keeps only the
// most specific member of each line of refinement (the model's MostSpecific),
// in order. Content that is not UTF-8 holds no text, so no value adapter is
// asked of it.
func settle(survivors []*urn.MediaUrn, valueAdapters *ValueAdapterRegistry, read content) ([]string, error) {
	text, isText := read.text()
	refined := make([]*urn.MediaUrn, 0, len(survivors))
	for _, survivor := range survivors {
		u := survivor
		if isText {
			refinedUrn, err := valueAdapters.RefineMediaUrn(survivor, text)
			if err != nil {
				return nil, err
			}
			u = refinedUrn
		}
		seen := false
		for _, prior := range refined {
			if prior.IsEquivalent(u) {
				seen = true
				break
			}
		}
		if !seen {
			refined = append(refined, u)
		}
	}
	all := formalOf(refined)
	kept := make([]string, 0, len(refined))
	for _, u := range refined {
		if decided(model.MostSpecific(all, u.Formal())) {
			kept = append(kept, u.String())
		}
	}
	return kept, nil
}

// PrimaryMedia is the one media a host that cannot ask uses, of what
// detection settled (FileMedia.Media): the most specific, the first of them on
// a tie (the model's Primary). It is taken only of what detection settles,
// never of the kinds an extension names (ExtensionMedia), which it would
// choose among by their order: a file known by its name alone is their join
// (ExtensionType). ok is false only for an empty list; a member that is no
// media URN is an error naming it.
func PrimaryMedia(mediaUrns []string) (primary string, ok bool, err error) {
	all := make([]taggedformal.Wf, 0, len(mediaUrns))
	for _, m := range mediaUrns {
		u, perr := urn.NewMediaUrnFromString(m)
		if perr != nil {
			return "", false, fmt.Errorf("'%s' is no media URN: %v", m, perr)
		}
		all = append(all, u.Formal())
	}
	position := decided(model.Primary(all))
	if !position.Valid {
		return "", false, nil
	}
	if !position.Value.IsUint64() || position.Value.Uint64() >= uint64(len(mediaUrns)) {
		panic(fmt.Sprintf("the model named position %s of a list of %d media", position.Value.String(), len(mediaUrns)))
	}
	return mediaUrns[position.Value.Uint64()], true, nil
}

// lowercaseExtension is a path's extension, lowercased: what follows the last
// '.' of its file name, and empty when the name has none, or has only a
// leading one (a dotfile).
func lowercaseExtension(path string) string {
	name := filepath.Base(path)
	dot := strings.LastIndex(name, ".")
	if dot <= 0 {
		return ""
	}
	return strings.ToLower(name[dot+1:])
}

// candidatesFor is the file media types a file with this extension can be,
// with their validation rules: the fabric's answer, loaded when first asked.
func candidatesFor(path, extension string, registry *fabric.FabricRegistry) ([]fileMediaCandidate, error) {
	if extension == "" {
		return nil, NoExtensionError(path)
	}
	defs, err := registry.FileMediaForExtension(extension)
	if err != nil {
		return nil, FabricUnavailableError(path, err.Error())
	}
	if len(defs) == 0 {
		return nil, UnknownExtensionError(path, extension)
	}
	candidates := make([]fileMediaCandidate, 0, len(defs))
	for _, def := range defs {
		u, err := urn.NewMediaUrnFromString(def.Urn)
		if err != nil {
			return nil, InspectionFailedError(path,
				fmt.Sprintf("the fabric's media definition '%s' has no valid URN: %v", def.Urn, err))
		}
		candidates = append(candidates, fileMediaCandidate{urn: u, validation: def.Validation})
	}
	return candidates, nil
}

// readPrefix is a file's size and the first MaxContentInspectionBytes of its
// content.
func readPrefix(path string) (uint64, []byte, error) {
	ioError := func(err error) error {
		switch {
		case os.IsNotExist(err):
			return NotFoundError(path)
		case os.IsPermission(err):
			return PermissionDeniedError(path)
		default:
			return IoError(path, err)
		}
	}
	info, err := os.Stat(path)
	if err != nil {
		return 0, nil, ioError(err)
	}
	file, err := os.Open(path)
	if err != nil {
		return 0, nil, ioError(err)
	}
	defer file.Close()
	content, err := io.ReadAll(io.LimitReader(file, MaxContentInspectionBytes))
	if err != nil {
		return 0, nil, ioError(err)
	}
	return uint64(info.Size()), content, nil
}

// consult asks every cartridge whose adapter covers a candidate what the file
// is. A cartridge that has nothing to claim gives no answer, and claims
// nothing. One that fails — its answer an error, or it could not be asked at
// all — judged nothing, so the file is not inspected: once every owner has
// been asked, the failures end detection as NotInspected, in the order the
// cartridges were asked, and no candidate is decided.
func consult(ctx context.Context, path string, candidates []fileMediaCandidate, adapters AdapterSource, invoker CartridgeAdapterInvoker) (adapterVerdict, error) {
	urns := make([]*urn.MediaUrn, 0, len(candidates))
	for _, c := range candidates {
		urns = append(urns, c.urn)
	}
	var verdict adapterVerdict
	var failures []InspectionFailure
	asked := make(map[string]bool)
	for _, match := range adapters.AdaptersFor(urns) {
		verdict.owners = append(verdict.owners, match.MediaUrn)
		if asked[match.CartridgeID] {
			continue
		}
		asked[match.CartridgeID] = true
		claims, err := invoker.InvokeAdapterSelection(ctx, match.CartridgeID, path)
		if err != nil {
			reason := err.Error()
			var resolverErr *InputResolverError
			if errors.As(err, &resolverErr) && resolverErr.Kind == InputErrInspectionFailed {
				reason = resolverErr.Reason
			}
			failures = append(failures, InspectionFailure{Cartridge: match.CartridgeID, Reason: reason})
			continue
		}
		for _, claim := range claims {
			u, perr := urn.NewMediaUrnFromString(claim)
			if perr != nil {
				fmt.Fprintf(os.Stderr,
					"[ERROR] cartridge '%s' claimed %s as '%s', which is no media URN: %v\n",
					match.CartridgeID, path, claim, perr)
				continue
			}
			verdict.claimed = append(verdict.claimed, u)
		}
	}
	if len(failures) > 0 {
		return verdict, NotInspectedError(path, failures)
	}
	return verdict, nil
}

// DetectFileMedia is what a file is, by its extension and its content: the one
// detection every host runs (see the top of this file). A host with no
// cartridges passes NoAdapters{} and NoInvoker{}.
func DetectFileMedia(
	ctx context.Context,
	path string,
	registry *fabric.FabricRegistry,
	adapters AdapterSource,
	invoker CartridgeAdapterInvoker,
	valueAdapters *ValueAdapterRegistry,
) (*FileMedia, error) {
	extension := lowercaseExtension(path)
	candidates, err := candidatesFor(path, extension, registry)
	if err != nil {
		return nil, err
	}
	sizeBytes, data, err := readPrefix(path)
	if err != nil {
		return nil, err
	}
	read := content{bytes: data, whole: uint64(len(data)) == sizeBytes}
	verdict, err := consult(ctx, path, candidates, adapters, invoker)
	if err != nil {
		return nil, err
	}
	survivors, two, err := survivingCandidates(read, candidates, verdict)
	if err != nil {
		return nil, InspectionFailedError(path, err.Error())
	}
	if two != nil {
		return nil, TwoKindsError(path, two.first.String(), two.second.String(), two.proven)
	}
	if len(survivors) == 0 {
		return nil, InspectionFailedError(path, fmt.Sprintf(
			"its content is none of the %d media types the fabric declares for .%s",
			len(candidates), extension))
	}
	found, err := settle(survivors, valueAdapters, read)
	if err != nil {
		return nil, InspectionFailedError(path, err.Error())
	}
	names := make([]string, 0, len(candidates))
	for _, c := range candidates {
		names = append(names, c.urn.String())
	}
	return &FileMedia{
		Path:       path,
		SizeBytes:  sizeBytes,
		Extension:  extension,
		Candidates: names,
		Media:      found,
	}, nil
}

// ExtensionMedia is what a file with this extension may be before its content
// is read: the kinds its extension names, in the candidates' order, each read
// complete. With no rules read and no cartridge asked, the model's rule keeps
// every base (bases_stand). A file of the extension is one of them, and their
// join is what it is by its name alone (ExtensionType); none of them is what
// it is by its name.
func ExtensionMedia(extension string, registry *fabric.FabricRegistry) ([]string, error) {
	kinds, err := extensionKinds(extension, registry)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(kinds))
	for _, u := range kinds {
		out = append(out, u.String())
	}
	return out, nil
}

// ExtensionType is what a file is by its extension alone, for a host without
// its bytes: the join of the kinds its extension names (ExtensionMedia), the
// least type that holds every one of them (.txt is
// media:enc=utf8;ext=txt;text=prose|pip-requirements). A plan begins on it
// only when every shape it may have, read complete, is a file type of the
// fabric, as the planner admits a source (MediaUrn.EndsOn over
// FabricRegistry.FileTypeBookends); an extension whose join has a shape that
// is no file type names no source, and is refused naming its kinds
// (InputErrNamesNoSource): .ts, TypeScript or a transport stream, joins to a
// type one of whose shapes is UTF-8 text with ext=ts. A host with the file in
// hand detects it (DetectFileMedia) instead.
func ExtensionType(extension string, registry *fabric.FabricRegistry) (*urn.MediaUrn, error) {
	extension = strings.ToLower(extension)
	kinds, err := extensionKinds(extension, registry)
	if err != nil {
		return nil, err
	}
	join := urn.LeastUpperBound(kinds)
	bookends, err := registry.FileTypeBookends()
	if err != nil {
		return nil, FabricUnavailableError("*."+extension, err.Error())
	}
	if _, ok := join.EndsOn(bookends); ok {
		return join, nil
	}
	names := make([]string, 0, len(kinds))
	for _, kind := range kinds {
		names = append(names, kind.String())
	}
	return nil, NamesNoSourceError(extension, names, join.String())
}

// extensionKinds is the kinds an extension names that stand before its
// content is read (ExtensionMedia).
func extensionKinds(extension string, registry *fabric.FabricRegistry) ([]*urn.MediaUrn, error) {
	candidates, err := candidatesFor("*."+extension, strings.ToLower(extension), registry)
	if err != nil {
		return nil, err
	}
	return standingKinds(candidates), nil
}
