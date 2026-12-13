package bifaci

import (
	"bytes"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	cborlib "github.com/fxamacker/cbor/v2"
	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	seriesOut    = "media:enc=utf8;series"
	fitOut       = "media:enc=utf8;fmt=json;record;regression"
	residualsOut = "media:enc=utf8;fmt=json;list;record;residual"
	noteOut      = "media:enc=utf8;note"
	rejectedOut  = "media:enc=utf8;rejected"
)

// regressCap is a cap with four outputs: the main one, a required sequence,
// an optional one, and an optional one that carries the input's type
// unchanged.
func regressCap(t *testing.T) *cap.Cap {
	t.Helper()
	parsed, err := urn.NewCapUrnFromString(`cap:in="` + seriesOut + `";regress;out="` + fitOut + `"`)
	require.NoError(t, err)
	stdin := seriesOut
	c := cap.NewCapWithArgs(parsed, "Regress", []string{"regress"},
		[]cap.CapArg{cap.NewCapArg(seriesOut, "series", true, []cap.ArgSource{{Stdin: &stdin}})})
	// The main output is not the first declared: it is found by its URN.
	residuals := cap.NewCapOutput(residualsOut, "residuals", "Residuals")
	residuals.IsSequence = true
	c.AddOutput(*residuals)
	c.AddOutput(*cap.NewCapOutput(fitOut, "fit", "The fit"))
	c.AddOutput(*cap.NewCapOutput(noteOut, "note", "A note").AsOptional(true))
	c.AddOutput(*cap.NewCapOutput(rejectedOut, "rejected", "Rejected input").AsOptional(true).CarryingInput())
	require.NoError(t, cap.ValidateCapDefinition(c), "the fixture is a valid definition")
	return c
}

// recordedOutputs is the outputs of `capUrn` on streams that write to memory.
type recordedOutputs struct {
	outputs *responseOutputs
	writer  *syncFrameWriter
	wire    *bytes.Buffer
}

func newRecordedOutputs(t *testing.T, capUrn string, manifest *CapManifest) *recordedOutputs {
	t.Helper()
	recorded := &recordedOutputs{wire: &bytes.Buffer{}}
	recorded.writer = newSyncFrameWriter(NewFrameWriter(recorded.wire), NewDropCounters(), NewStragglerCounters())
	rid := NewMessageIdRandom()
	opened := 0
	served, err := urn.NewCapUrnFromString(capUrn)
	require.NoError(t, err)
	definition := definitionFor(manifest, served)
	require.NotNil(t, definition, "'%s' has a definition to be served with", capUrn)
	outputs, err := responseOutputsForCap(capUrn, definition, implementationName(manifest), func(label string, output *string, rule labelRule) outputStream {
		opened++
		stream := newThreadSafeEmitter(recorded.writer, rid, nil, "s"+string(rune('0'+opened)), label, DefaultMaxChunk, nil, 0)
		stream.output = output
		stream.labelRule = rule
		return stream
	})
	require.NoError(t, err, "the cap's outputs")
	for _, output := range outputs.all() {
		output.stream.(*threadSafeEmitter).outputs = outputs
	}
	recorded.outputs = outputs
	return recorded
}

// started is one STREAM_START that was sent.
type started struct {
	output     string // the output it names; "" for none
	label      string
	isSequence bool
	streamID   string
}

func (r *recordedOutputs) frames(t *testing.T) []Frame {
	t.Helper()
	return decodeWireFrames(t, r.wire.Bytes())
}

func startsOf(frames []Frame) []started {
	var sent []started
	for _, frame := range frames {
		if frame.FrameType != FrameTypeStreamStart {
			continue
		}
		each := started{label: *frame.MediaUrn, streamID: *frame.StreamId}
		if frame.Output != nil {
			each.output = *frame.Output
		}
		if frame.IsSequence != nil {
			each.isSequence = *frame.IsSequence
		}
		sent = append(sent, each)
	}
	return sent
}

func startNaming(t *testing.T, sent []started, output string) started {
	t.Helper()
	for _, each := range sent {
		if each.output == output {
			return each
		}
	}
	t.Fatalf("no STREAM_START names %q: %+v", output, sent)
	return started{}
}

// TEST7273: a handler may state what an output gave, inside what the output
// declares, before its stream starts. A declared cap's main output takes a
// label inside its declared out=, read complete, and its STREAM_START carries
// it; another output takes one inside its own URN, read complete. A label outside the
// output, one stated after the stream started, one on the main output of an
// effect=none cap and one on an output that carries the input are each
// refused, naming the stream's default label and the label stated.
func Test7273_a_handler_states_what_an_output_gave_inside_what_it_declares(t *testing.T) {
	media := func(text string) string {
		parsed, err := urn.NewMediaUrnFromString(text)
		require.NoError(t, err)
		return parsed.String()
	}
	declaredOut := media("media:enc=utf8;fmt=json;?list;?record")
	save := `cap:in="media:enc=utf8;fmt=json;!ext";save;out="` + declaredOut + `"`
	listOfRecords := media("media:enc=utf8;fmt=json;list;record")
	yaml := media("media:enc=utf8;fmt=yaml")
	refusal := func(err error) string {
		require.Error(t, err, "the label is refused")
		return err.Error()
	}

	// Inside the declared output: the stream opens with the stated label.
	recorded := newRecordedOutputs(t, save, definedCaps(save))
	main := recorded.outputs.main.stream
	require.NoError(t, main.Label(listOfRecords))
	require.NoError(t, main.startDeclared(false))
	assert.Equal(t, listOfRecords, startsOf(recorded.frames(t))[0].label)
	// Once the stream has started, its label is said.
	after := refusal(main.Label(listOfRecords))
	assert.Contains(t, after, "before the stream starts")
	assert.Contains(t, after, listOfRecords)

	// Unstated, the stream opens with its default: the declared output.
	recorded = newRecordedOutputs(t, save, definedCaps(save))
	require.NoError(t, recorded.outputs.main.stream.startDeclared(false))
	assert.Equal(t, declaredOut, startsOf(recorded.frames(t))[0].label)

	// Outside the declared output: refused, naming both, and nothing sent.
	recorded = newRecordedOutputs(t, save, definedCaps(save))
	main = recorded.outputs.main.stream
	outside := refusal(main.Label(yaml))
	assert.Contains(t, outside, yaml)
	assert.Contains(t, outside, declaredOut)
	// A tag the declared output does not say, read complete, is outside it.
	refusal(main.Label(media("media:enc=utf8;fmt=json;record;table")))
	require.NoError(t, main.startDeclared(false))
	assert.Equal(t, declaredOut, startsOf(recorded.frames(t))[0].label, "a refused label is not kept")

	// The main output of an effect=none cap is what it was sent.
	tidy := `cap:effect=none;in="media:enc=utf8;fmt=json";tidy;out="media:enc=utf8;fmt=json"`
	recorded = newRecordedOutputs(t, tidy, definedCaps(tidy))
	fixed := refusal(recorded.outputs.main.stream.Label(listOfRecords))
	assert.Contains(t, fixed, "fixed by its input")
	assert.Contains(t, fixed, listOfRecords)
	assert.Contains(t, fixed, media("media:enc=utf8;fmt=json"))

	// Another output: inside its own URN read complete it is stated, a tag
	// the URN does not say is outside it, and an output that carries the
	// input takes none.
	definition := regressCap(t)
	manifest := createTestManifest("Regress", "1.0.0", "Test", []*cap.Cap{definition})
	recorded = newRecordedOutputs(t, definition.UrnString(), manifest)
	noteUrn := media("media:note;enc=utf8")
	shortNote := media("media:enc=utf8;note;short")
	note, err := recorded.outputs.streamFor(noteOut)
	require.NoError(t, err)
	more := refusal(note.Label(shortNote))
	assert.Contains(t, more, noteOut)
	assert.Contains(t, more, shortNote)
	require.NoError(t, note.Label(noteUrn))
	require.NoError(t, note.(outputStream).startDeclared(false))
	assert.Equal(t, noteUrn, startNaming(t, startsOf(recorded.frames(t)), noteOut).label)
	residuals, err := recorded.outputs.streamFor(residualsOut)
	require.NoError(t, err)
	outsideNote := refusal(residuals.Label(shortNote))
	assert.Contains(t, outsideNote, residualsOut)
	assert.Contains(t, outsideNote, shortNote)
	rejected, err := recorded.outputs.streamFor(rejectedOut)
	require.NoError(t, err)
	assert.Contains(t, refusal(rejected.Label(media(seriesOut))), "fixed by its input")
}

// TEST12719: a request answers on every output its cap declares. Each has a
// stream of its own, carrying the label of what it holds: the main output the
// label the cap's effect derives, another output its own URN, and one that
// carries the input the cap's declared input. The main output's stream names
// no output — it is the cap's answer — and every other stream names the
// output it is. An output is found by its media URN as a tagged URN; one the
// cap does not declare is an UnknownOutputError.
func Test12719_a_request_answers_on_every_declared_output(t *testing.T) {
	definition := regressCap(t)
	manifest := createTestManifest("Regress", "1.0.0", "Test", []*cap.Cap{definition})
	recorded := newRecordedOutputs(t, definition.UrnString(), manifest)
	req := &Request{emitter: recorded.outputs.main.stream}

	// The main output is the one whose URN is `out=`, wherever it is declared.
	stream := func(mediaUrn string) StreamEmitter {
		found, err := req.OutputFor(mediaUrn)
		require.NoError(t, err, mediaUrn)
		return found
	}
	assert.Same(t, req.Output(), stream(fitOut))
	assert.Same(t, req.Output(), stream("media:regression;record;fmt=json;enc=utf8"))
	// Another output, with its tags in another order, is the same stream.
	residuals := stream(residualsOut)
	assert.Same(t, residuals, stream("media:residual;record;list;fmt=json;enc=utf8"))
	assert.NotSame(t, residuals, req.Output())
	// Any stream of the request leads to the others.
	fromResiduals, err := OutputFor(residuals, noteOut)
	require.NoError(t, err)
	assert.Same(t, stream(noteOut), fromResiduals)

	for _, each := range []struct {
		urn      string
		sequence bool
	}{{fitOut, false}, {residualsOut, true}, {noteOut, false}, {rejectedOut, false}} {
		output := stream(each.urn).(outputStream)
		assert.False(t, output.isStarted(), each.urn)
		require.NoError(t, output.startDeclared(each.sequence))
		assert.True(t, output.isStarted(), each.urn)
		require.NoError(t, output.closeStream())
	}
	sent := startsOf(recorded.frames(t))
	require.Len(t, sent, 4)
	// Exactly one stream names no output: the main one.
	var unnamed []started
	for _, each := range sent {
		if each.output == "" {
			unnamed = append(unnamed, each)
		}
		assert.NotEqual(t, fitOut, each.output, "the main output is not named")
	}
	require.Len(t, unnamed, 1, "%+v", sent)
	assert.Equal(t, fitOut, unnamed[0].label, "the main output carries the label the effect derives")
	assert.Equal(t, residualsOut, startNaming(t, sent, residualsOut).label, "another output carries its own URN")
	assert.True(t, startNaming(t, sent, residualsOut).isSequence)
	assert.Equal(t, noteOut, startNaming(t, sent, noteOut).label)
	assert.Equal(t, seriesOut, startNaming(t, sent, rejectedOut).label, "an output that carries the input is labelled with it")
	ids := map[string]bool{}
	for _, each := range sent {
		ids[each.streamID] = true
	}
	assert.Len(t, ids, 4, "each output has a stream of its own")

	// What the cap does not declare is not an output of it — a tag short or a
	// tag more is another URN.
	for _, unknown := range []string{"media:enc=utf8", "media:enc=utf8;fmt=json;record", "media:enc=utf8;note;extra", "not a urn"} {
		_, err := req.OutputFor(unknown)
		var refused *UnknownOutputError
		require.ErrorAs(t, err, &refused, unknown)
		assert.Equal(t, definition.UrnString(), refused.CapUrn)
		assert.Equal(t, unknown, refused.Output)
		assert.Contains(t, err.Error(), "declares no output '"+unknown+"'")
	}

	// A stream that belongs to no declared set of outputs is the one output
	// there is: nothing is known of it but that it is the answer.
	bare := newThreadSafeEmitter(recorded.writer, NewMessageIdRandom(), nil, "bare", "media:", DefaultMaxChunk, nil, 0)
	only, err := OutputFor(bare, "media:")
	require.NoError(t, err)
	assert.Same(t, StreamEmitter(bare), only)
	_, err = OutputFor(bare, noteOut)
	var refused *UnknownOutputError
	require.ErrorAs(t, err, &refused)
	_, err = OutputFor(bare, "not a urn")
	require.ErrorAs(t, err, &refused)
}

// liveRun runs `handler` as the handler of one request for `capUrn`, the way
// the runtime does, and returns every frame it put on the wire.
func liveRun(t *testing.T, capUrn string, manifest *CapManifest, handler HandlerFunc) []Frame {
	t.Helper()
	return liveRunAs(t, NewMessageIdRandom(), capUrn, manifest, handler)
}

// liveRunAs is liveRun for a request that arrived with the id given.
func liveRunAs(t *testing.T, requestID MessageId, capUrn string, manifest *CapManifest, handler HandlerFunc) []Frame {
	t.Helper()
	var wire bytes.Buffer
	writer := newSyncFrameWriter(NewFrameWriter(&wire), NewDropCounters(), NewStragglerCounters())
	input := newUnboundedFrameChan()
	input.Close()
	runLiveHandler(&liveHandlerRequest{
		requestID: requestID,
		capUrn:    capUrn,
		pattern:   capUrn,
		handler:   handler,
		frames:    input,
		terminal:  &terminalClaim{},
	}, manifest, writer, DefaultLimits(), &sync.Map{}, nil)
	return decodeWireFrames(t, wire.Bytes())
}

func countOf(frames []Frame, frameType FrameType) int {
	count := 0
	for _, frame := range frames {
		if frame.FrameType == frameType {
			count++
		}
	}
	return count
}

// residualsOnly writes two residual rows and nothing else, or fails after.
func residualsOnly(fail bool) HandlerFunc {
	return func(_ <-chan Frame, emitter StreamEmitter, _ PeerInvoker) error {
		residuals, err := OutputFor(emitter, residualsOut)
		if err != nil {
			return err
		}
		for _, row := range []int{1, 2} {
			if err := residuals.EmitListItem(row); err != nil {
				return err
			}
		}
		if fail {
			return errors.New("no fit")
		}
		return nil
	}
}

func silent(<-chan Frame, StreamEmitter, PeerInvoker) error { return nil }

// mainOnly writes one value on the main output and nothing else.
func mainOnly(_ <-chan Frame, emitter StreamEmitter, _ PeerInvoker) error {
	return emitter.EmitCbor([]byte("the fit"))
}

// TEST7370: what the runtime does for an output the handler did not write to,
// once it has returned OK. A required single value fails the request,
// HANDLER_ERROR, class internal, naming the cartridge, the output and the cap;
// nothing is closed or made up for it. A required sequence is sent as an empty
// sequence: STREAM_START stating a sequence, then STREAM_END promising no
// chunks. An optional output is not sent: it did not fire.
func Test7370_an_unwritten_required_value_fails_and_a_required_sequence_is_empty(t *testing.T) {
	definition := regressCap(t)
	manifest := createTestManifest("Regress", "1.0.0", "Test", []*cap.Cap{definition})

	// The fit written, nothing else: the residuals are an empty sequence, the
	// optional outputs are not sent.
	all := liveRun(t, definition.UrnString(), manifest, mainOnly)
	sent := startsOf(all)
	require.Len(t, sent, 2, "the fit and the empty residuals, nothing optional: %+v", sent)
	residuals := startNaming(t, sent, residualsOut)
	assert.True(t, residuals.isSequence, "the residuals are declared a sequence")
	var residualFrames []Frame
	for _, frame := range all {
		if frame.StreamId != nil && *frame.StreamId == residuals.streamID {
			residualFrames = append(residualFrames, frame)
		}
	}
	require.Len(t, residualFrames, 2, "STREAM_START and STREAM_END only")
	require.Equal(t, FrameTypeStreamEnd, residualFrames[1].FrameType)
	require.NotNil(t, residualFrames[1].ChunkCount)
	assert.Equal(t, uint64(0), *residualFrames[1].ChunkCount)
	assert.Equal(t, 2, countOf(all, FrameTypeStreamEnd))
	assert.Equal(t, FrameTypeEnd, all[len(all)-1].FrameType)

	// Nothing written: the fit is missing, and the request fails.
	all = liveRun(t, definition.UrnString(), manifest, silent)
	assert.Empty(t, startsOf(all), "nothing is sent for a request that failed")
	require.Len(t, all, 1)
	require.Equal(t, FrameTypeErr, all[0].FrameType)
	assert.Equal(t, "HANDLER_ERROR", all[0].ErrorCode())
	class, err := all[0].AttributionClass()
	require.NoError(t, err)
	assert.Equal(t, AttributionClassInternal, class)
	assert.Equal(t, "Regress did not give its output 'fit', which "+definition.UrnString()+" requires as one value", all[0].ErrorMessage())
}

// TEST7371: a label a handler states for an output other than the main one is
// held to that output read complete: an output does not give what it does not
// mention. An output declared media:enc=utf8;fmt=json refuses
// media:enc=utf8;fmt=json;record, naming both, and takes
// media:enc=utf8;fmt=json; one declared media:enc=utf8;fmt=json;?record takes
// both.
func Test7371_another_outputs_stated_label_is_inside_it_read_complete(t *testing.T) {
	media := func(text string) string {
		parsed, err := urn.NewMediaUrnFromString(text)
		require.NoError(t, err)
		return parsed.String()
	}
	json := media("media:enc=utf8;fmt=json")
	record := media("media:enc=utf8;fmt=json;record")
	summarize := func(data string) *recordedOutputs {
		parsed, err := urn.NewCapUrnFromString(`cap:in="media:enc=utf8";summarize;out="media:enc=utf8;summary"`)
		require.NoError(t, err)
		stdin := "media:enc=utf8"
		c := cap.NewCapWithArgs(parsed, "Summarize", []string{"summarize"},
			[]cap.CapArg{cap.NewCapArg("media:enc=utf8", "input", true, []cap.ArgSource{{Stdin: &stdin}})})
		c.AddOutput(*cap.NewCapOutput("media:enc=utf8;summary", "summary", "The summary"))
		c.AddOutput(*cap.NewCapOutput(data, "data", "What it read"))
		require.NoError(t, cap.ValidateCapDefinition(c), "the fixture is a valid definition")
		return newRecordedOutputs(t, c.UrnString(), createTestManifest("Summarize", "1.0.0", "Test", []*cap.Cap{c}))
	}

	recorded := summarize("media:enc=utf8;fmt=json")
	data, err := recorded.outputs.streamFor("media:enc=utf8;fmt=json")
	require.NoError(t, err)
	refused := data.Label(record)
	require.Error(t, refused)
	assert.Contains(t, refused.Error(), record)
	assert.Contains(t, refused.Error(), json+"'")
	require.NoError(t, data.Label(json))
	require.NoError(t, data.(outputStream).startDeclared(false))
	assert.Equal(t, json, startsOf(recorded.frames(t))[0].label)

	for _, stated := range []string{record, json} {
		recorded := summarize("media:enc=utf8;fmt=json;?record")
		data, err := recorded.outputs.streamFor("media:enc=utf8;fmt=json;?record")
		require.NoError(t, err)
		require.NoError(t, data.Label(stated), stated)
		require.NoError(t, data.(outputStream).startDeclared(false))
		assert.Equal(t, stated, startsOf(recorded.frames(t))[0].label)
	}
}

// inspectorManifest is a manifest of identity and `caps`.
func inspectorManifest(t *testing.T, name string, caps ...*cap.Cap) *CapManifest {
	t.Helper()
	identity, err := cap.IdentityCap()
	require.NoError(t, err)
	return createTestManifest(name, "1.0.0", "Test", append([]*cap.Cap{identity}, caps...))
}

// TEST7358: a cartridge that inspects no file answers adapter selection with
// no claim: the runtime serves the cap with its own definition, whose output
// is optional, whether or not the manifest declares it, and its default
// handler drains the content it is given and ends the request with END and no
// stream, never ERR. A manifest that declares the cap as the library defines
// it is served the same way.
func Test7358_the_default_adapter_selection_ends_with_no_stream(t *testing.T) {
	declaredCap, err := cap.AdapterSelectionCap()
	require.NoError(t, err)
	for how, manifest := range map[string]*CapManifest{
		"left out of": inspectorManifest(t, "Plain"),
		"declared by": inspectorManifest(t, "Plain", declaredCap),
	} {
		runtime, err := NewCartridgeRuntimeWithManifest(manifest)
		require.NoError(t, err)
		handler, pattern, err := runtime.FindHandlerWithPattern(standard.CapAdapterSelection)
		require.NoError(t, err)
		require.NotNil(t, handler, "with the cap %s the manifest, the runtime serves adapter selection", how)
		all := liveRun(t, pattern, manifest, handler)
		assert.Empty(t, startsOf(all), "with the cap %s the manifest, no claim opens no stream", how)
		require.Len(t, all, 1, "with the cap %s the manifest: %+v", how, all)
		assert.Equal(t, FrameTypeEnd, all[0].FrameType, "with the cap %s the manifest, no claim ends with END", how)
	}
}

// TEST7359: a manifest that declares one of the runtime's built-in caps with
// another output contract than the runtime serves it with is refused when the
// runtime is made, naming the cartridge, the cap and the output: adapter
// selection declared with its output required.
func Test7359_a_built_in_cap_declared_with_another_output_contract_is_refused(t *testing.T) {
	required, err := cap.AdapterSelectionCap()
	require.NoError(t, err)
	for i := range required.Outputs {
		required.Outputs[i].Optional = false
	}
	_, err = NewCartridgeRuntimeWithManifest(inspectorManifest(t, "Inspector", required))
	require.Error(t, err, "the manifest is refused")
	assert.Equal(t,
		"the manifest of 'Inspector' declares the runtime's cap '"+required.UrnString()+"' with the output 'output' "+
			"(media:adapter-selection;enc=utf8;fmt=json;record), required as one value, where the runtime serves it as "+
			"'output' (media:adapter-selection;enc=utf8;fmt=json;record), optional as one value; the runtime serves it "+
			"with its own definition",
		err.Error())
}

// TEST7360: every cap the runtime serves has a definition, the manifest's or
// the runtime's own: a handler registered for a cap with neither is never
// chosen, so a request for that cap has no handler (a REQ for it is answered
// NO_HANDLER). Declared in the manifest, the same cap is served.
func Test7360_a_handler_for_a_cap_with_no_definition_is_never_chosen(t *testing.T) {
	const shout = `cap:in="media:enc=utf8";shout;out="media:enc=utf8;shouted"`
	undeclared, err := NewCartridgeRuntimeWithManifest(inspectorManifest(t, "Plain"))
	require.NoError(t, err)
	undeclared.Register(shout, silent)
	assert.Nil(t, mustFindHandler(t, undeclared, shout), "a handler for a cap the manifest does not define is never chosen")
	declared, err := NewCartridgeRuntimeWithManifest(definedCaps(shout))
	require.NoError(t, err)
	declared.Register(shout, silent)
	assert.NotNil(t, mustFindHandler(t, declared, shout), "the cap the manifest defines is served")
}

// TEST12720: what the runtime sends for outputs the handler did not write to,
// once it has returned, beyond TEST7370. A handler that wrote a required
// sequence and not the required single value fails, and what it wrote is left
// open — the request ends with ERR. A handler that failed gets nothing sent on
// its behalf. A cap whose `out=` is void has no output; a main output declared
// a sequence is sent empty; one declared optional is not sent.
func Test12720_unwritten_outputs_when_the_handler_returns(t *testing.T) {
	definition := regressCap(t)
	manifest := createTestManifest("Regress", "1.0.0", "Test", []*cap.Cap{definition})

	// The residuals written, the fit not: the request fails naming the fit,
	// and the residuals' stream is not closed for it.
	all := liveRun(t, definition.UrnString(), manifest, residualsOnly(false))
	sent := startsOf(all)
	require.Len(t, sent, 1, "%+v", sent)
	assert.Equal(t, residualsOut, sent[0].output)
	assert.Equal(t, 0, countOf(all, FrameTypeStreamEnd))
	assert.Equal(t, 0, countOf(all, FrameTypeEnd))
	require.Equal(t, FrameTypeErr, all[len(all)-1].FrameType)
	assert.Contains(t, all[len(all)-1].ErrorMessage(), "'fit'")

	// The stream a handler is given is its cap's main output: what it writes
	// there is the cap's answer, on the stream that names no output.
	all = liveRun(t, definition.UrnString(), manifest, mainOnly)
	sent = startsOf(all)
	answer := startNaming(t, sent, "")
	wrote := 0
	for _, frame := range all {
		if frame.FrameType == FrameTypeChunk {
			wrote++
			assert.Equal(t, answer.streamID, *frame.StreamId, "the chunk is on the main output's stream")
		}
	}
	assert.Equal(t, 1, wrote)

	// A failed handler: only what it wrote itself, and that left open — the
	// request ends with ERR, not with outputs made up for it.
	all = liveRun(t, definition.UrnString(), manifest, residualsOnly(true))
	sent = startsOf(all)
	require.Len(t, sent, 1, "%+v", sent)
	assert.Equal(t, residualsOut, sent[0].output)
	assert.Equal(t, 0, countOf(all, FrameTypeStreamEnd))
	assert.Equal(t, 0, countOf(all, FrameTypeEnd))
	assert.Equal(t, 1, countOf(all, FrameTypeErr))
	assert.Equal(t, "no fit", all[len(all)-1].ErrorMessage(), "its own failure")

	// A cap whose `out=` is void has no output: nothing is opened for it, and
	// the request still ends.
	sink := `cap:in="media:enc=utf8";sink;out=media:void`
	all = liveRun(t, sink, definedCaps(sink), silent)
	assert.Empty(t, startsOf(all))
	require.Len(t, all, 1)
	assert.Equal(t, FrameTypeEnd, all[0].FrameType)

	// The main output's label follows the cap's effect, and is not its name:
	// a cap that passes its input through labels the stream with the input's
	// type and names the output its `out=`.
	pass := `cap:effect=none;in="media:enc=utf8;line";out="media:enc=utf8";pass`
	sent = startsOf(liveRun(t, pass, definedCaps(pass), mainOnly))
	require.Len(t, sent, 1)
	assert.Equal(t, "", sent[0].output, "the main output's stream names no output")
	derived, err := DeriveResponseMedia(pass)
	require.NoError(t, err)
	assert.Equal(t, derived, sent[0].label)
	assert.NotEqual(t, "media:enc=utf8", sent[0].label, "the label is the input's type")

	// An output the definition marks optional and the handler does not write
	// is not sent even when it is the main one.
	parsed, err := urn.NewCapUrnFromString(`cap:in="media:enc=utf8";maybe;out="media:enc=utf8;found"`)
	require.NoError(t, err)
	stdin := "media:enc=utf8"
	maybe := cap.NewCapWithArgs(parsed, "Maybe", []string{"maybe"},
		[]cap.CapArg{cap.NewCapArg("media:enc=utf8", "text", true, []cap.ArgSource{{Stdin: &stdin}})})
	maybe.AddOutput(*cap.NewCapOutput("media:enc=utf8;found", "found", "What was found").AsOptional(true))
	require.NoError(t, cap.ValidateCapDefinition(maybe))
	all = liveRun(t, maybe.UrnString(), createTestManifest("Maybe", "1.0.0", "Test", []*cap.Cap{maybe}), silent)
	assert.Empty(t, startsOf(all))
	assert.Equal(t, 1, countOf(all, FrameTypeEnd))

	// A MAIN output declared a sequence and never written is an empty
	// sequence too: the stream says what the definition says.
	parsed, err = urn.NewCapUrnFromString(`cap:in="media:enc=utf8";lines;out="media:enc=utf8;line"`)
	require.NoError(t, err)
	lines := cap.NewCapWithArgs(parsed, "Lines", []string{"lines"},
		[]cap.CapArg{cap.NewCapArg("media:enc=utf8", "text", true, []cap.ArgSource{{Stdin: &stdin}})})
	every := cap.NewCapOutput("media:enc=utf8;line", "lines", "Every line")
	every.IsSequence = true
	lines.AddOutput(*every)
	require.NoError(t, cap.ValidateCapDefinition(lines))
	sent = startsOf(liveRun(t, lines.UrnString(), createTestManifest("Lines", "1.0.0", "Test", []*cap.Cap{lines}), silent))
	require.Len(t, sent, 1)
	assert.Equal(t, "", sent[0].output)
	assert.True(t, sent[0].isSequence, "the main output is declared a sequence")
}

// TEST12722: a command line has one standard output, and it carries the cap's
// main output. A stream of another output is recognised by the output it is —
// not by what it carries, which may be the same type — and its data is not
// printed.
func Test12722_standard_output_carries_the_main_output(t *testing.T) {
	definition := regressCap(t)
	manifest := createTestManifest("Regress", "1.0.0", "Test", []*cap.Cap{definition})
	outputs, err := responseOutputsForCap(definition.UrnString(), definition, manifest.Name, func(label string, output *string, rule labelRule) outputStream {
		return &cliStreamEmitter{unprinted: output != nil, defaultLabel: label, labelRule: rule}
	})
	require.NoError(t, err)
	for _, output := range outputs.all() {
		output.stream.(*cliStreamEmitter).outputs = outputs
	}
	main := outputs.main.stream.(*cliStreamEmitter)
	assert.False(t, main.unprinted, "the main output is printed")
	require.Len(t, outputs.others, 3)
	for _, mediaUrn := range []string{residualsOut, noteOut, rejectedOut} {
		other, err := OutputFor(main, mediaUrn)
		require.NoError(t, err, mediaUrn)
		stream := other.(*cliStreamEmitter)
		assert.True(t, stream.unprinted, mediaUrn)
		// What a handler writes to it is accepted without being read: a value
		// the printed stream refuses is taken here.
		require.NoError(t, stream.EmitCbor(42), "an unprinted stream takes any value")
		require.NoError(t, stream.EmitListItem(map[string]interface{}{"no": "value field"}))
	}
	// The same value on the printed stream is read, and refused.
	assert.Error(t, main.EmitCbor(42))
	// Nothing is owed on a command line for an output nobody wrote to.
	require.NoError(t, outputs.finish())

	// Through the command-line dispatch itself: what the handler writes to
	// the stream it is given reaches standard output, and what it writes to
	// another output does not.
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	require.NoError(t, err)
	handler := func(input <-chan Frame, emitter StreamEmitter, _ PeerInvoker) error {
		for range input {
		}
		if err := emitter.Write([]byte("the fit")); err != nil {
			return err
		}
		note, err := OutputFor(emitter, noteOut)
		if err != nil {
			return err
		}
		if err := note.Write([]byte("a note")); err != nil {
			return err
		}
		return note.EmitCbor([]byte("another note"))
	}
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	saved := os.Stdout
	os.Stdout = writer
	dispatchErr := runtime.dispatchCliPayload(definition, handler, nil)
	os.Stdout = saved
	require.NoError(t, writer.Close())
	printed, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, dispatchErr)
	assert.Equal(t, "the fit", string(printed))
}

// valueChunk is one CHUNK of `stream` carrying `value`.
func valueChunk(t *testing.T, rid MessageId, stream string, index uint64, value interface{}) Frame {
	t.Helper()
	payload, err := cborlib.Marshal(value)
	require.NoError(t, err)
	return *NewChunk(rid, stream, 0, payload, index, ComputeChecksum(payload))
}

func feedFrames(frames ...Frame) <-chan Frame {
	ch := make(chan Frame, len(frames))
	for _, frame := range frames {
		ch <- frame
	}
	close(ch)
	return ch
}

// TEST12730: a peer call's response has one stream per output the callee
// answers on. The stream that names no output is the callee's main output:
// its items are the response's data. A stream that names an output yields
// items tagged with it, and they are not part of the data a caller collects.
// The response ends at the request's END, not at the first stream's end.
func Test12730_a_peer_response_has_a_stream_per_output(t *testing.T) {
	rid := NewMessageIdRandom()
	const rest = "media:enc=utf8;split-rest"
	single := false
	frames := func() <-chan Frame {
		return feedFrames(
			// The other output starts first, ends first, and carries the
			// same type as the main one.
			*NewStreamStart(rid, "rest", "media:enc=utf8", &single).ForOutput(rest),
			valueChunk(t, rid, "rest", 0, []byte("R1")),
			*NewStreamStart(rid, "head", "media:enc=utf8", &single),
			valueChunk(t, rid, "head", 0, []byte("H1")),
			valueChunk(t, rid, "rest", 1, []byte("R2")),
			*NewStreamEnd(rid, "rest", 2),
			valueChunk(t, rid, "head", 1, []byte("H2")),
			*NewStreamEnd(rid, "head", 2),
			*NewEnd(rid, nil),
		)
	}

	// Item by item: which output each belongs to, in arrival order.
	type seen struct{ output, text string }
	var items []seen
	response := DemuxPeerResponse(frames())
	for {
		item, more := response.Recv()
		if !more {
			break
		}
		require.NoError(t, item.DataErr)
		require.Nil(t, item.LogFrame)
		output := item.Output
		if item.IsDataItem {
			require.Equal(t, "", item.Output, "data of the main output names none")
			output = "main"
		}
		items = append(items, seen{output, string(item.DataValue.([]byte))})
	}
	assert.Equal(t, []seen{{rest, "R1"}, {"main", "H1"}, {rest, "R2"}, {"main", "H2"}}, items,
		"everything up to END, each item under its own output")

	// A caller that collects the cap's answer gets the main output only.
	collected, err := DemuxPeerResponse(frames()).CollectBytes()
	require.NoError(t, err)
	assert.Equal(t, "H1H2", string(collected))

	// One value is the main output's one value, whatever else was answered.
	value, err := DemuxPeerResponse(feedFrames(
		*NewStreamStart(rid, "rest", "media:enc=utf8", &single).ForOutput(rest),
		valueChunk(t, rid, "rest", 0, []byte("R1")),
		*NewStreamEnd(rid, "rest", 1),
		*NewStreamStart(rid, "head", "media:enc=utf8", &single),
		valueChunk(t, rid, "head", 0, []byte("H1")),
		*NewStreamEnd(rid, "head", 1),
		*NewEnd(rid, nil),
	)).CollectValue()
	require.NoError(t, err)
	assert.Equal(t, []byte("H1"), value)

	// A chunk for a stream that was never started is not data of any output,
	// and the response ends there: what follows it is not read.
	stray := DemuxPeerResponse(feedFrames(
		valueChunk(t, rid, "ghost", 0, []byte("?")),
		*NewStreamStart(rid, "head", "media:enc=utf8", &single),
		valueChunk(t, rid, "head", 0, []byte("H1")),
		*NewEnd(rid, nil),
	))
	item, more := stray.Recv()
	require.True(t, more)
	require.Error(t, item.DataErr)
	assert.Contains(t, item.DataErr.Error(), "was not started: ghost")
	_, more = stray.Recv()
	assert.False(t, more)
	// So does a second STREAM_START for a stream: which of the two the chunks
	// after it belong to is not something to guess.
	twice := DemuxPeerResponse(feedFrames(
		*NewStreamStart(rid, "head", "media:enc=utf8", &single),
		valueChunk(t, rid, "head", 0, []byte("H1")),
		*NewStreamStart(rid, "head", "media:enc=utf8", &single).ForOutput(rest),
		valueChunk(t, rid, "head", 1, []byte("H2")),
		*NewEnd(rid, nil),
	))
	item, more = twice.Recv()
	require.True(t, more)
	require.NoError(t, item.DataErr)
	item, more = twice.Recv()
	require.True(t, more)
	require.Error(t, item.DataErr)
	assert.Contains(t, item.DataErr.Error(), "a second STREAM_START for stream 'head'")
	_, more = twice.Recv()
	assert.False(t, more)

	// What goes wrong on another output's stream is an error of the response:
	// it is tagged with its output, and a collector does not pass over it.
	broken := func() <-chan Frame {
		damaged := valueChunk(t, rid, "rest", 0, []byte("R1"))
		wrong := *damaged.Checksum + 1
		damaged.Checksum = &wrong
		return feedFrames(
			*NewStreamStart(rid, "rest", "media:enc=utf8", &single).ForOutput(rest),
			*NewStreamStart(rid, "head", "media:enc=utf8", &single),
			valueChunk(t, rid, "head", 0, []byte("H1")),
			damaged,
			*NewStreamEnd(rid, "rest", 1),
			*NewStreamEnd(rid, "head", 1),
			*NewEnd(rid, nil),
		)
	}
	var tagged []PeerResponseItem
	failing := DemuxPeerResponse(broken())
	for {
		item, more := failing.Recv()
		if !more {
			break
		}
		if item.DataErr != nil {
			tagged = append(tagged, item)
		}
	}
	require.Len(t, tagged, 1)
	assert.Equal(t, rest, tagged[0].Output)
	_, err = DemuxPeerResponse(broken()).CollectBytes()
	require.ErrorContains(t, err, "checksum mismatch")
	_, err = DemuxPeerResponse(broken()).CollectValue()
	require.ErrorContains(t, err, "checksum mismatch")
	_, err = DemuxPeerResponse(broken()).CollectBytesForwarding(&cliStreamEmitter{unprinted: true}, 0, 1)
	require.ErrorContains(t, err, "checksum mismatch")

	// A response whose frames stop before END was cut short, however many of
	// its streams had ended.
	_, err = DemuxPeerResponse(feedFrames(
		*NewStreamStart(rid, "head", "media:enc=utf8", &single),
		valueChunk(t, rid, "head", 0, []byte("H1")),
		*NewStreamEnd(rid, "head", 1),
	)).CollectBytes()
	assert.ErrorIs(t, err, ErrAbandoned)

	// A sequence stream of another output that stops mid-item is an error of
	// that output, at its end — and at END for a stream that never ended.
	sequence := true
	whole, err := cborlib.Marshal("a long enough item")
	require.NoError(t, err)
	half := whole[:len(whole)/2]
	for _, ending := range [][]Frame{
		{*NewStreamEnd(rid, "rows", 1), *NewEnd(rid, nil)},
		{*NewEnd(rid, nil)},
	} {
		sent := []Frame{
			*NewStreamStart(rid, "rows", "media:enc=utf8", &sequence).ForOutput(rest),
			*NewChunk(rid, "rows", 0, half, 0, ComputeChecksum(half)),
		}
		partial := DemuxPeerResponse(feedFrames(append(sent, ending...)...))
		item, more := partial.Recv()
		require.True(t, more)
		assert.Equal(t, rest, item.Output)
		assert.False(t, item.IsDataItem)
		assert.Error(t, item.DataErr, "an item cut short")
		_, more = partial.Recv()
		assert.False(t, more)
	}

	// Over the wire: as a cartridge consumes a peer's response it credits
	// each stream by name. A grant that names no stream reaches a callee
	// with several only by guessing.
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	require.NoError(t, err)
	answer := make(chan []byte, 1)
	runtime.Register(testCapUrn, func(input <-chan Frame, _ StreamEmitter, peer PeerInvoker) error {
		for range input {
		}
		reply, err := peer.Invoke(`cap:in="media:void";split;out="media:enc=utf8"`, nil)
		if err != nil {
			return err
		}
		data, err := DemuxPeerResponse(reply).CollectBytes()
		if err != nil {
			return err
		}
		answer <- data
		return nil
	})
	// A window of four: a grant goes out for every two chunks consumed.
	hostWriter, sent, _ := startTestCartridge(t, runtime, 4)
	caller := NewMessageIdRandom()
	require.NoError(t, hostWriter.WriteFrame(NewReq(caller, testCapUrn, []byte{}, "application/cbor")))
	require.NoError(t, hostWriter.WriteFrame(NewEnd(caller, nil)))
	next := func() Frame {
		select {
		case frame, open := <-sent:
			require.True(t, open, "the runtime stopped")
			return frame
		case <-time.After(20 * time.Second):
			t.Fatal("the runtime sent nothing")
			return Frame{}
		}
	}
	// The cartridge calls its peer: its REQ, then the END of its arguments.
	var callee MessageId
	for called := false; !called; {
		frame := next()
		switch {
		case frame.FrameType == FrameTypeReq:
			callee = frame.Id
		case frame.FrameType == FrameTypeEnd && frame.Id.ToString() == callee.ToString():
			called = true
		}
	}
	// The peer answers on two streams, four chunks each.
	require.NoError(t, hostWriter.WriteFrame(NewStreamStart(callee, "rest", "media:enc=utf8", &single).ForOutput(rest)))
	require.NoError(t, hostWriter.WriteFrame(NewStreamStart(callee, "head", "media:enc=utf8", &single)))
	for index := uint64(0); index < 4; index++ {
		for _, stream := range []string{"rest", "head"} {
			chunk := valueChunk(t, callee, stream, index, []byte{stream[0], byte('0' + index)})
			require.NoError(t, hostWriter.WriteFrame(&chunk))
		}
	}
	require.NoError(t, hostWriter.WriteFrame(NewStreamEnd(callee, "rest", 4)))
	require.NoError(t, hostWriter.WriteFrame(NewStreamEnd(callee, "head", 4)))
	require.NoError(t, hostWriter.WriteFrame(NewEnd(callee, nil)))

	granted := map[string]uint64{}
	for ended := false; !ended; {
		frame := next()
		switch {
		case frame.FrameType == FrameTypeCredit && frame.Id.ToString() == callee.ToString():
			require.NotNil(t, frame.StreamId, "every grant names its stream")
			require.NotNil(t, frame.Credit)
			granted[*frame.StreamId] += *frame.Credit
		case frame.FrameType == FrameTypeErr:
			t.Fatalf("the request failed: %s", frame.ErrorMessage())
		case frame.FrameType == FrameTypeEnd && frame.Id.ToString() == caller.ToString():
			ended = true
		}
	}
	assert.Equal(t, "h0h1h2h3", string(<-answer), "the caller collected the main output")
	require.Len(t, granted, 2, "%v", granted)
	// Each stream's grants cover what was consumed of THAT stream — half a
	// window at a time, four chunks each — although the two streams' chunks
	// arrived in turn: a stream is not credited for what another delivered.
	assert.Equal(t, uint64(4), granted["rest"], "%v", granted)
	assert.Equal(t, uint64(4), granted["head"], "%v", granted)
}

// driveOneRequest sends one request's frames to `runtime` over the wire and
// returns the frames of that request it sent back, up to the terminal one.
func driveOneRequest(t *testing.T, runtime *CartridgeRuntime, rid MessageId, frames ...*Frame) []Frame {
	t.Helper()
	hostWriter, sent, _ := startTestCartridge(t, runtime, DefaultInitialCredit)
	for _, frame := range frames {
		require.NoError(t, hostWriter.WriteFrame(frame))
	}
	var reply []Frame
	deadline := time.After(20 * time.Second)
	for {
		select {
		case frame, open := <-sent:
			if !open {
				t.Fatalf("the runtime stopped before ending the request: %v", reply)
			}
			if frame.Id.ToString() != rid.ToString() {
				continue
			}
			reply = append(reply, frame)
			if frame.FrameType == FrameTypeEnd || frame.FrameType == FrameTypeErr {
				return reply
			}
		case <-deadline:
			t.Fatalf("the request was not ended: %v", reply)
		}
	}
}

// TEST12721: a request stream names no output: the argument of a peer call
// is identified by its media URN alone. (That one which does name an output
// is refused where it is read is TEST12731.)
func Test12721_a_request_stream_names_no_output(t *testing.T) {
	var wire bytes.Buffer
	writer := newSyncFrameWriter(NewFrameWriter(&wire), NewDropCounters(), NewStragglerCounters())
	var pending sync.Map
	peer := newPeerInvokerImpl(writer, &pending, DefaultMaxChunk, nil, 0)

	_, err := peer.Invoke(`cap:in="media:enc=utf8;prompt";ask;out="media:enc=utf8"`, []cap.CapArgumentValue{
		{MediaUrn: "media:enc=utf8;prompt", Value: []byte("why")},
		{MediaUrn: "media:enc=utf8;model-spec", Value: []byte("small")},
	})
	require.NoError(t, err)

	sent := startsOf(decodeWireFrames(t, wire.Bytes()))
	require.Len(t, sent, 2, "one stream per argument")
	for _, start := range sent {
		assert.Equal(t, "", start.output, "an argument stream does not carry key 21")
	}
	assert.Equal(t, "media:enc=utf8;prompt", sent[0].label)
	assert.Equal(t, "media:enc=utf8;model-spec", sent[1].label)
}

// TEST12731: a request stream names no output: an argument is identified by
// its media URN alone. A request stream that does name one is refused where
// it is read — the request ends with a protocol error, nothing of the stream
// reaches the handler as an argument, and the handler is not left waiting:
// its input ends short of END.
func Test12731_a_request_stream_that_names_an_output_is_refused(t *testing.T) {
	const capUrn = `cap:in="media:enc=utf8";echo-named;out="media:enc=utf8"`
	run := func(named bool) (reply []Frame, handled []Frame) {
		runtime, err := NewCartridgeRuntimeWithManifest(definedCaps(capUrn))
		require.NoError(t, err)
		returned := make(chan []Frame, 1)
		runtime.Register(capUrn, func(frames <-chan Frame, emitter StreamEmitter, _ PeerInvoker) error {
			var read []Frame
			for frame := range frames {
				read = append(read, frame)
			}
			returned <- read
			if len(read) == 0 || read[len(read)-1].FrameType != FrameTypeEnd {
				return ErrAbandoned
			}
			return emitter.EmitCbor([]byte("ok"))
		})
		rid := NewMessageIdRandom()
		start := NewStreamStart(rid, "arg0", "media:enc=utf8", nil)
		if named {
			start.ForOutput("media:enc=utf8;kept")
		}
		payload, err := cborlib.Marshal([]byte("x"))
		require.NoError(t, err)
		reply = driveOneRequest(t, runtime, rid,
			NewReq(rid, capUrn, []byte{}, "application/cbor"),
			start,
			NewChunk(rid, "arg0", 0, payload, 0, ComputeChecksum(payload)),
			NewStreamEnd(rid, "arg0", 1),
			NewEnd(rid, nil),
		)
		select {
		case handled = <-returned:
		case <-time.After(20 * time.Second):
			t.Fatal("the handler was left waiting for input")
		}
		return reply, handled
	}

	// An argument, as every request stream is.
	reply, handled := run(false)
	assert.Equal(t, 0, countOf(reply, FrameTypeErr))
	assert.Equal(t, 1, countOf(reply, FrameTypeEnd))
	assert.Equal(t, 1, countOf(handled, FrameTypeStreamStart), "the argument reaches the handler")
	assert.Equal(t, 1, countOf(handled, FrameTypeEnd))

	// The same stream naming an output: a response stream where an argument
	// belongs.
	reply, handled = run(true)
	refused := reply[len(reply)-1]
	require.Equal(t, FrameTypeErr, refused.FrameType, "the request is refused: %v", reply)
	assert.Equal(t, "PROTOCOL_ERROR", refused.ErrorCode())
	assert.Contains(t, refused.ErrorMessage(), "names an output")
	assert.Contains(t, refused.ErrorMessage(), "media:enc=utf8;kept")
	assert.Equal(t, 0, countOf(reply, FrameTypeEnd))
	assert.Equal(t, 0, countOf(handled, FrameTypeStreamStart), "nothing of the request is read as an argument")
	assert.Equal(t, 0, countOf(handled, FrameTypeChunk))
	assert.Equal(t, 0, countOf(handled, FrameTypeEnd), "the handler's input ends short of END")
}

// TEST8098: a request whose id is a number, as a host may give it, is answered
// like any other: each output the cap declares is opened on a stream of its
// own, and none of them is named from the id's text, which for a number is as
// short as one digit.
func Test8098_a_request_with_a_numeric_id_opens_a_stream_for_each_output(t *testing.T) {
	definition := regressCap(t)
	manifest := createTestManifest("Regress", "1.0.0", "Test", []*cap.Cap{definition})

	for _, id := range []uint64{0, 5, 12345678901} {
		all := liveRunAs(t, NewMessageIdFromUint(id), definition.UrnString(), manifest, mainOnly)
		sent := startsOf(all)
		ids := map[string]bool{}
		for _, each := range sent {
			ids[each.streamID] = true
		}
		assert.Len(t, ids, len(sent), "request %d: each stream has an id of its own: %+v", id, sent)
		assert.Len(t, sent, 2, "request %d: the fit, and the residuals as an empty sequence", id)
		assert.Equal(t, 0, countOf(all, FrameTypeErr), "request %d: the request did not fail", id)
	}
}
