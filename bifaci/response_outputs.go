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
	// media URN for a cap served without a definition.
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

// responseOutputsForCap returns the outputs of `capUrn` as `manifest` defines
// it.
//
// `open` builds one stream from the default label its STREAM_START carries,
// the output it names (nil for the main output) and the rule a label its
// handler states is held to. The main output's default is the label the cap
// URN's effect derives (DeriveResponseMedia) and it names no output; another
// output's is its own media URN, or the cap's declared input when it carries
// the input, and it names itself. A cap served without a definition in the
// manifest (a built-in the cartridge did not advertise) answers on the one
// output its URN states.
func responseOutputsForCap(
	capUrn string,
	manifest *CapManifest,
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
	var definition *cap.Cap
	if manifest != nil {
		advertised := manifest.AllCaps()
		for i := range advertised {
			if advertised[i].Urn.Equals(parsed) {
				definition = &advertised[i]
				break
			}
		}
	}
	var declaredMain *cap.CapOutput
	if definition != nil {
		declaredMain = definition.MainOutput()
	}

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

	outputs := &responseOutputs{capUrn: capUrn, implementation: "the cartridge"}
	if manifest != nil {
		outputs.implementation = manifest.Name
	}
	outputs.main = responseOutput{
		urn:  outSpec,
		name: parsed.OutSpec(),
		// A cap whose `out=` is void has no output: its stream exists for
		// progress and logs, and is never opened on the handler's behalf.
		required: !outSpec.IsEquivalent(void),
		stream:   open(mainLabel, nil, labelRuleForMainOutput(parsed)),
	}
	if declaredMain != nil {
		if outputs.main.urn, err = parse(declaredMain.MediaUrn); err != nil {
			return nil, err
		}
		outputs.main.name = declaredMain.Name
		outputs.main.required = outputs.main.required && !declaredMain.Optional
		outputs.main.isSequence = declaredMain.IsSequence
	}

	if definition == nil {
		return outputs, nil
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
