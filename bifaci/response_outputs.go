package bifaci

import (
	"fmt"

	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
)

// The outputs a request answers on (13.2 §Outputs).
//
// A cap answers with one stream per output its definition declares. The
// stream of its main output names none — it is the cap's answer; the stream of
// another output names the output it is (STREAM_START key 21).

// UnknownOutputError says a handler asked for an output its cap does not
// declare.
type UnknownOutputError struct {
	CapUrn string
	Output string
}

func (e *UnknownOutputError) Error() string {
	return fmt.Sprintf("Cap '%s' declares no output '%s'", e.CapUrn, e.Output)
}

// labelRuleKind says which outputs a stated label must lie inside.
type labelRuleKind int

const (
	// labelFixed: the stream's type is fixed by its input — the main output
	// of an effect=none or effect=patch cap, an output that carries the
	// input. It takes no stated label.
	labelFixed labelRuleKind = iota
	// labelDeclared: the main output of a declared cap. A stated label is
	// inside the declared out= read complete, as the proved model's audit
	// decides (CapUrn.DeclaredOutputHolds).
	labelDeclared
	// labelWithin: an output other than the main one. A stated label, read
	// complete, is inside its media URN read complete
	// (MediaUrn.WithinComplete): an output does not give what it does not
	// mention.
	labelWithin
)

// labelRule is what a handler may state of what an output stream gave (13.2
// §Response media labeling): the rule a stream's Label holds a stated label
// to. The runtime opens every response stream with a default label; a handler
// may narrow it, inside what the output declares, before the stream starts.
type labelRule struct {
	kind labelRuleKind
	// cap is the cap whose main output a labelDeclared stream is.
	cap *urn.CapUrn
	// output is the media URN a labelWithin stream's output declares.
	output *urn.MediaUrn
}

// labelRuleForMainOutput is the rule for the main output of `capUrn`.
func labelRuleForMainOutput(capUrn *urn.CapUrn) labelRule {
	if capUrn.Effect() == urn.CapEffectDeclared {
		return labelRule{kind: labelDeclared, cap: capUrn}
	}
	// effect=none and effect=patch fix the type by the input; ?effect says
	// nothing of what the cap gives, so no response is labelled for it at all
	// (DeriveResponseMedia refuses it).
	return labelRule{kind: labelFixed}
}

// check says whether `stated` may label a stream whose default label is
// `defaultLabel`; the error it returns when it may not names both.
func (r labelRule) check(defaultLabel string, stated *urn.MediaUrn) error {
	refused := func(why string) error {
		return fmt.Errorf("the stream labelled '%s' cannot be labelled '%s': %s", defaultLabel, stated, why)
	}
	switch r.kind {
	case labelDeclared:
		holds, err := r.cap.DeclaredOutputHolds(stated)
		if err != nil {
			return refused(err.Error())
		}
		if !holds {
			return refused(fmt.Sprintf("it is not inside the declared output '%s'", r.cap.OutSpec()))
		}
		return nil
	case labelWithin:
		if !stated.WithinComplete(r.output) {
			return refused(fmt.Sprintf("it is not inside the output '%s'", r.output))
		}
		return nil
	default:
		return refused("this output's type is fixed by its input")
	}
}

// parseStatedLabel reads a label a handler states, refusing one that is no
// media URN with the stream's default label named.
func parseStatedLabel(defaultLabel, mediaUrn string) (*urn.MediaUrn, error) {
	stated, err := urn.NewMediaUrnFromString(mediaUrn)
	if err != nil {
		return nil, fmt.Errorf("the stream labelled '%s' cannot be labelled '%s': it is not a media URN: %w", defaultLabel, mediaUrn, err)
	}
	return stated, nil
}

// outputStream is a response stream the runtime can open and close on a
// handler's behalf.
type outputStream interface {
	StreamEmitter
	// isStarted reports whether the stream's STREAM_START was sent.
	isStarted() bool
	// startDeclared opens the stream, empty, in the cardinality its output
	// declares.
	startDeclared(isSequence bool) error
	// closeStream ends a started stream.
	closeStream() error
}

// responseOutput is one output a request answers on, and its stream.
type responseOutput struct {
	// urn is the output's media URN: its identity, and — for an output other
	// than the main one — what its STREAM_START names.
	urn *urn.MediaUrn
	// name is what a failure names the output by: its declared name, or its
	// media URN for the void `out=` of a cap that declares no output.
	name string
	// required: whether the cap requires this output. When the handler
	// returns without writing to it, a required sequence is sent empty (a
	// sequence of no items); a required single value fails the request, since
	// an empty value is not known to be of the output's type; an optional
	// output is not sent — it did not fire.
	required bool
	// isSequence is the declared cardinality: whether a required output never
	// written is an empty sequence or a missing value.
	isSequence bool
	stream     outputStream
}

// responseOutputs is the outputs of the cap a request is for: its main output
// and every other output its definition declares, each with a stream of its
// own.
type responseOutputs struct {
	capUrn string
	// implementation is what a failure names the cartridge serving the cap
	// by: its manifest's name.
	implementation string
	main           responseOutput
	others         []responseOutput
}

// responseOutputsForCap returns the outputs of `capUrn` as `definition`
// declares them: the definition the runtime serves the request's cap with
// (definitionFor), the runtime's own for its built-in caps and the
// manifest's for every other. `implementation` is what a failure names the
// cartridge by.
//
// `open` builds one stream from the default label its STREAM_START carries,
// the output it names (nil for the main output) and the rule a label its
// handler states is held to. The main output's default is the label the cap
// URN's effect derives (DeriveResponseMedia) and it names no output; another
// output's is its own media URN, or the cap's declared input when it carries
// the input, and it names itself. A cap whose `out=` is void has no output:
// its main stream exists for progress and logs, and is never opened on the
// handler's behalf.
func responseOutputsForCap(
	capUrn string,
	definition *cap.Cap,
	implementation string,
	open func(label string, output *string, rule labelRule) outputStream,
) (*responseOutputs, error) {
	parsed, err := urn.NewCapUrnFromString(capUrn)
	if err != nil {
		return nil, fmt.Errorf("'%s': %w", capUrn, err)
	}
	parse := func(text string) (*urn.MediaUrn, error) {
		media, err := urn.NewMediaUrnFromString(text)
		if err != nil {
			return nil, fmt.Errorf("cap '%s' declares an output that is not a media URN ('%s'): %w", capUrn, text, err)
		}
		return media, nil
	}
	declaredMain := definition.MainOutput()

	outSpec, err := parse(parsed.OutSpec())
	if err != nil {
		return nil, err
	}
	void, err := parse(standard.MediaVoid)
	if err != nil {
		return nil, err
	}
	mainLabel, err := DeriveResponseMedia(capUrn)
	if err != nil {
		return nil, err
	}

	outputs := &responseOutputs{capUrn: capUrn, implementation: implementation}
	switch {
	case declaredMain != nil:
		mainUrn, err := parse(declaredMain.MediaUrn)
		if err != nil {
			return nil, err
		}
		outputs.main = responseOutput{
			urn:        mainUrn,
			name:       declaredMain.Name,
			required:   !declaredMain.Optional,
			isSequence: declaredMain.IsSequence,
			stream:     open(mainLabel, nil, labelRuleForMainOutput(parsed)),
		}
	case outSpec.IsEquivalent(void):
		outputs.main = responseOutput{
			urn:    outSpec,
			name:   parsed.OutSpec(),
			stream: open(mainLabel, nil, labelRuleForMainOutput(parsed)),
		}
	default:
		return nil, fmt.Errorf("the definition of cap '%s' declares no output for its out= '%s'", definition.UrnString(), parsed.OutSpec())
	}

	for i := range definition.Outputs {
		output := &definition.Outputs[i]
		if output == declaredMain {
			continue
		}
		outputUrn, err := parse(output.MediaUrn)
		if err != nil {
			return nil, err
		}
		label := output.MediaUrn
		rule := labelRule{kind: labelWithin, output: outputUrn}
		if output.Carries != nil {
			label = parsed.InSpec()
			rule = labelRule{kind: labelFixed}
		}
		named := output.MediaUrn
		outputs.others = append(outputs.others, responseOutput{
			urn:        outputUrn,
			name:       output.Name,
			required:   !output.Optional,
			isSequence: output.IsSequence,
			stream:     open(label, &named, rule),
		})
	}
	return outputs, nil
}

// runtimeDefinitions are the definitions of the caps the runtime serves
// itself — identity, discard and adapter selection — which it holds whether
// or not a manifest declares them.
var runtimeDefinitions = func() []*cap.Cap {
	identity, err := cap.IdentityCap()
	if err != nil {
		panic(fmt.Sprintf("BUG: the identity cap is invalid: %v", err))
	}
	discard, err := cap.DiscardCap()
	if err != nil {
		panic(fmt.Sprintf("BUG: the discard cap is invalid: %v", err))
	}
	adapterSelection, err := cap.AdapterSelectionCap()
	if err != nil {
		panic(fmt.Sprintf("BUG: the adapter-selection cap is invalid: %v", err))
	}
	return []*cap.Cap{identity, discard, adapterSelection}
}()

// definitionFor returns the definition `served` is served with: the
// runtime's own for one of its built-in caps, else the manifest's. nil for a
// cap with neither, which no handler serves.
func definitionFor(manifest *CapManifest, served *urn.CapUrn) *cap.Cap {
	for _, definition := range runtimeDefinitions {
		if definition.Urn.IsEquivalent(served) {
			return definition
		}
	}
	if manifest != nil {
		advertised := manifest.AllCaps()
		for i := range advertised {
			if advertised[i].Urn.IsEquivalent(served) {
				return &advertised[i]
			}
		}
	}
	return nil
}

// implementationName is what a failure names the cartridge by: its
// manifest's name.
func implementationName(manifest *CapManifest) string {
	if manifest == nil {
		return "the cartridge"
	}
	return manifest.Name
}

// outputContract is an output's contract, as a person reads it.
func outputContract(output *cap.CapOutput) string {
	need := "required"
	if output.Optional {
		need = "optional"
	}
	shape := "as one value"
	if output.IsSequence {
		shape = "as a sequence"
	}
	carries := ""
	if output.Carries != nil {
		carries = ", carrying the input"
	}
	return fmt.Sprintf("'%s' (%s), %s %s%s", output.Name, output.MediaUrn, need, shape, carries)
}

// anotherOutputContract says why `declared`, a manifest's definition of one
// of the runtime's built-in caps, does not have the output contract of `own`,
// the runtime's: "" when it does.
func anotherOutputContract(own *cap.Cap, declared *cap.Cap) string {
	sameUrn := func(a, b string) bool {
		left, errA := urn.NewMediaUrnFromString(a)
		right, errB := urn.NewMediaUrnFromString(b)
		return errA == nil && errB == nil && left.IsEquivalent(right)
	}
	sameCarries := func(a, b *cap.OutputCarries) bool {
		return (a == nil) == (b == nil) && (a == nil || *a == *b)
	}
	for i := range own.Outputs {
		output := &own.Outputs[i]
		var found *cap.CapOutput
		for j := range declared.Outputs {
			if sameUrn(declared.Outputs[j].MediaUrn, output.MediaUrn) {
				found = &declared.Outputs[j]
				break
			}
		}
		if found == nil {
			return "without the output " + outputContract(output)
		}
		if found.Optional != output.Optional || found.IsSequence != output.IsSequence || !sameCarries(found.Carries, output.Carries) {
			return fmt.Sprintf("with the output %s, where the runtime serves it as %s", outputContract(found), outputContract(output))
		}
	}
	for j := range declared.Outputs {
		extra := &declared.Outputs[j]
		known := false
		for i := range own.Outputs {
			if sameUrn(own.Outputs[i].MediaUrn, extra.MediaUrn) {
				known = true
				break
			}
		}
		if !known {
			return fmt.Sprintf("with the output %s, which the runtime's definition does not have", outputContract(extra))
		}
	}
	return ""
}

// refuseAnotherBuiltInContract refuses a manifest that declares one of the
// runtime's built-in caps with another output contract than the runtime
// serves it with, naming the cap and the output.
func refuseAnotherBuiltInContract(manifest *CapManifest) error {
	for _, own := range runtimeDefinitions {
		advertised := manifest.AllCaps()
		for i := range advertised {
			if !advertised[i].Urn.IsEquivalent(own.Urn) {
				continue
			}
			if why := anotherOutputContract(own, &advertised[i]); why != "" {
				return fmt.Errorf(
					"the manifest of '%s' declares the runtime's cap '%s' %s; the runtime serves it with its own definition",
					manifest.Name, own.UrnString(), why,
				)
			}
		}
	}
	return nil
}

func (o *responseOutputs) all() []*responseOutput {
	every := []*responseOutput{&o.main}
	for i := range o.others {
		every = append(every, &o.others[i])
	}
	return every
}

// streamFor returns the stream of the output `mediaUrn` identifies, by
// tagged-URN equivalence — the way an input stream is found.
func (o *responseOutputs) streamFor(mediaUrn string) (StreamEmitter, error) {
	wanted, err := urn.NewMediaUrnFromString(mediaUrn)
	if err != nil {
		return nil, &UnknownOutputError{CapUrn: o.capUrn, Output: mediaUrn}
	}
	for _, output := range o.all() {
		if output.urn.IsEquivalent(wanted) {
			return output.stream, nil
		}
	}
	return nil, &UnknownOutputError{CapUrn: o.capUrn, Output: mediaUrn}
}

// finish ends every output once the handler has returned successfully: a
// stream the handler wrote to is closed; a required sequence it never wrote to
// is opened and closed empty; an optional output it never wrote to sends
// nothing. A required single value it never wrote to fails the request, before
// any output is closed: an empty value is not known to be of the output's type.
func (o *responseOutputs) finish() error {
	for _, output := range o.all() {
		if output.required && !output.isSequence && !output.stream.isStarted() {
			return fmt.Errorf("%s did not give its output '%s', which %s requires as one value",
				o.implementation, output.name, o.capUrn)
		}
	}
	for _, output := range o.all() {
		if !output.stream.isStarted() {
			if !output.required {
				continue
			}
			if err := output.stream.startDeclared(true); err != nil {
				return err
			}
		}
		if err := output.stream.closeStream(); err != nil {
			return err
		}
	}
	return nil
}

// outputSet is implemented by the emitters the runtime gives a handler: each
// knows the outputs of the request it belongs to.
type outputSet interface {
	requestOutputs() *responseOutputs
}

// OutputFor returns the stream of the declared output `mediaUrn` identifies
// (tagged-URN equivalence), given any stream of the same request — the one a
// handler is handed is its cap's main output. The main output's URN gives the
// main output's stream. A URN the cap does not declare is an
// *UnknownOutputError.
//
// A stream that belongs to no declared set of outputs (one a caller built
// itself) is the one output there is, and nothing is known of it.
func OutputFor(emitter StreamEmitter, mediaUrn string) (StreamEmitter, error) {
	if set, declared := emitter.(outputSet); declared {
		if outputs := set.requestOutputs(); outputs != nil {
			return outputs.streamFor(mediaUrn)
		}
	}
	wanted, err := urn.NewMediaUrnFromString(mediaUrn)
	if err != nil {
		return nil, &UnknownOutputError{Output: mediaUrn}
	}
	identity, err := urn.NewMediaUrnFromString(standard.MediaIdentity)
	if err != nil {
		panic(fmt.Sprintf("the identity media URN does not parse: %v", err))
	}
	if !identity.IsEquivalent(wanted) {
		return nil, &UnknownOutputError{Output: mediaUrn}
	}
	return emitter, nil
}

// OutputFor returns the stream of the declared output `mediaUrn` identifies.
// The main output's URN gives the same stream as Output.
func (r *Request) OutputFor(mediaUrn string) (StreamEmitter, error) {
	return OutputFor(r.emitter, mediaUrn)
}
