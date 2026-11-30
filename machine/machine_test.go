package machine

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/fabric"
	"github.com/machinefabric/capdag-go/media"
	"github.com/machinefabric/capdag-go/planner"
	"github.com/machinefabric/capdag-go/urn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ===================================================================
// Test fixtures
// ===================================================================

// buildCap constructs a *cap.Cap with a single-stdin-arg per entry in
// argMediaUrns. Slot identity == stdin URN for each arg.
func buildCap(capUrnStr, title string, argMediaUrns []string, outputMediaUrn string) *cap.Cap {
	capUrnParsed, err := urn.NewCapUrnFromString(capUrnStr)
	if err != nil {
		panic("test fixture: invalid cap URN " + capUrnStr + ": " + err.Error())
	}
	args := make([]cap.CapArg, len(argMediaUrns))
	// Each arg has a name of its own (RULE17): the first is `input`, the
	// rest `arg1`, `arg2`, …
	for i, mu := range argMediaUrns {
		stdinVal := mu
		name := "input"
		if i > 0 {
			name = fmt.Sprintf("arg%d", i)
		}
		args[i] = cap.NewCapArg(mu, name, true, []cap.ArgSource{{Stdin: &stdinVal}})
	}
	outMedia := outputMediaUrn
	output := cap.NewCapOutput(outMedia, "output", "output of "+title)
	return &cap.Cap{
		Urn:     capUrnParsed,
		Title:   title,
		Aliases: []string{"test-fixture://" + title},
		Args:    args,
		Outputs: []cap.CapOutput{*output},
	}
}

// admitted is what a planner search gave, failing the test when the search
// refused its source.
func admitted[T any](value T, err *planner.PlannerError) T {
	if err != nil {
		panic(err.Error())
	}
	return value
}

// registryWith builds a test FabricRegistry pre-populated with the given caps.
func registryWith(caps []*cap.Cap) *fabric.FabricRegistry {
	r := fabric.NewForTest()
	r.AddCapsToCache(caps)
	return r
}

// mediaUrn parses a media URN string; panics on failure.
func mediaUrn(s string) *urn.MediaUrn {
	m, err := urn.NewMediaUrnFromString(s)
	if err != nil {
		panic("test fixture: invalid media URN " + s + ": " + err.Error())
	}
	return m
}

// capUrnVal parses a cap URN string; panics on failure.
func capUrnVal(s string) *urn.CapUrn {
	c, err := urn.NewCapUrnFromString(s)
	if err != nil {
		panic("test fixture: invalid cap URN " + s + ": " + err.Error())
	}
	return c
}

// foreachStep builds a StepTypeForEach StrandStep.
func foreachStep(mediaUrnStr string) *planner.StrandStep {
	u := mediaUrn(mediaUrnStr)
	step := planner.NewStrandStep(planner.StepTypeForEach, u, u)
	step.MediaDef = u
	return step
}

// collectStep builds a StepTypeCollect StrandStep.
func collectStep(mediaUrnStr string) *planner.StrandStep {
	u := mediaUrn(mediaUrnStr)
	step := planner.NewStrandStep(planner.StepTypeCollect, u, u)
	step.MediaDef = u
	return step
}

// capStep builds a StepTypeCap StrandStep with a single main input fed by the
// strand input. Chained fixtures wire the predecessor via chainCapSteps
// (below). New in the explicit-inputs model (v3): the LOOP keyword is retired
// and IsLoop is derived from cardinality — see resolvePreInterned.
func capStep(capUrnStr, title, from, to string) *planner.StrandStep {
	fromUrn := mediaUrn(from)
	step := planner.NewStrandStep(planner.StepTypeCap, fromUrn, mediaUrn(to))
	step.CapUrnVal = capUrnVal(capUrnStr)
	step.StepTitle = title
	step.Inputs = []planner.CapInput{
		{ArgUrn: fromUrn, Source: planner.NewArgSourceStrandInput()},
	}
	return step
}

// chainCapSteps wires a sequence of steps into a linear chain: each cap step
// after the first takes its single main input from the immediately preceding
// cap step's output (ForEach/Collect steps are passed over — they are
// cardinality transitions, not producers). Under the explicit-inputs model a
// chained fixture must name its predecessor rather than rely on position, so
// fixtures that build linear strands wrap their step slice in this before
// constructing the Strand. Mirrors Rust test_fixtures::chain_cap_steps.
func chainCapSteps(steps []*planner.StrandStep) []*planner.StrandStep {
	var prevCapToken planner.StepToken
	haveProducer := false
	for _, step := range steps {
		token := step.TokenId
		if step.StepType == planner.StepTypeCap {
			if haveProducer && len(step.Inputs) > 0 {
				step.Inputs[0].Source = planner.NewArgSourceStep(prevCapToken)
			}
			prevCapToken = token
			haveProducer = true
		}
	}
	return steps
}

// strandFromSteps wraps steps into a Strand.
func strandFromSteps(steps []*planner.StrandStep, description string) *planner.Strand {
	steps = chainCapSteps(steps)
	totalSteps := len(steps)
	capStepCount := 0
	for _, s := range steps {
		if s.StepType == planner.StepTypeCap {
			capStepCount++
		}
	}
	sourceMediaUrn := steps[0].FromSpec
	targetMediaUrn := steps[len(steps)-1].ToSpec
	return &planner.Strand{
		Steps:          steps,
		SourceMediaUrn: sourceMediaUrn,
		TargetMediaUrn: targetMediaUrn,
		TotalSteps:     totalSteps,
		CapStepCount:   capStepCount,
		Description:    description,
	}
}

// ===================================================================
// Cap definitions used across tests
// ===================================================================

func extractCapDef() *cap.Cap {
	return buildCap(
		`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`,
		"extract",
		[]string{"media:document;ext=pdf"},
		`media:txt;enc=utf8`,
	)
}

func embedCapDef() *cap.Cap {
	return buildCap(
		`cap:in="media:enc=utf8";embed;out="media:vec;record"`,
		"embed",
		[]string{"media:enc=utf8"},
		`media:vec;record`,
	)
}

func pdfToTxtStrand() *planner.Strand {
	return strandFromSteps(
		[]*planner.StrandStep{
			capStep(
				`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`,
				"extract",
				"media:document;ext=pdf",
				`media:txt;enc=utf8`,
			),
		},
		"pdf to txt",
	)
}

func txtToVecStrand() *planner.Strand {
	return strandFromSteps(
		[]*planner.StrandStep{
			capStep(
				`cap:in="media:enc=utf8";embed;out="media:vec;record"`,
				"embed",
				`media:txt;enc=utf8`,
				`media:vec;record`,
			),
		},
		"txt to vec",
	)
}

// ===================================================================
// FromStrand tests
// ===================================================================

// TEST1135: MachineStrand::node_urn(id) returns the MediaUrn at that NodeId. For a single-cap strand (pdf → extract → txt), there are exactly two nodes and each returns a valid URN.
func Test1135_StrandNodeUrnReturnsMediaUrnAtNodeId(t *testing.T) {
	registry := registryWith([]*cap.Cap{extractCapDef()})
	m, err := FromStrand(pdfToTxtStrand(), registry)
	if err != nil {
		t.Fatalf("FromStrand failed: %s", err)
	}
	strand := m.Strands()[0]

	for id := range strand.Nodes() {
		nodeUrn := strand.NodeUrn(NodeId(id))
		if nodeUrn.String() == "" {
			t.Fatalf("node_urn(%d) must return a non-empty URN", id)
		}
	}
}

// TEST1155: Building a machine from one strand produces one strand with one resolved edge.
func Test1155_FromStrandProducesSingleStrandMachine(t *testing.T) {
	registry := registryWith([]*cap.Cap{extractCapDef()})
	m, err := FromStrand(pdfToTxtStrand(), registry)
	if err != nil {
		t.Fatalf("FromStrand failed: %s", err)
	}
	if m.StrandCount() != 1 {
		t.Fatalf("expected 1 strand, got %d", m.StrandCount())
	}
	if len(m.Strands()[0].Edges()) != 1 {
		t.Fatalf("expected 1 edge in strand, got %d", len(m.Strands()[0].Edges()))
	}
}

// TEST1156: Building from multiple strands keeps them disjoint and preserves input strand order.
func Test1156_FromStrandsKeepStrandsDisjoint(t *testing.T) {
	registry := registryWith([]*cap.Cap{extractCapDef(), embedCapDef()})
	m, err := FromStrands([]*planner.Strand{pdfToTxtStrand(), txtToVecStrand()}, registry)
	if err != nil {
		t.Fatalf("FromStrands failed: %s", err)
	}
	if m.StrandCount() != 2 {
		t.Fatalf("FromStrands must keep input strands as disjoint MachineStrands; got %d", m.StrandCount())
	}
	if len(m.Strands()[0].Edges()) != 1 {
		t.Fatalf("strand 0: expected 1 edge, got %d", len(m.Strands()[0].Edges()))
	}
	if len(m.Strands()[1].Edges()) != 1 {
		t.Fatalf("strand 1: expected 1 edge, got %d", len(m.Strands()[1].Edges()))
	}
	// Strand order must match input order.
	if !containsStr(m.Strands()[0].Edges()[0].CapUrn.String(), "extract") {
		t.Errorf("strand 0 should use extract cap, got %s", m.Strands()[0].Edges()[0].CapUrn)
	}
	if !containsStr(m.Strands()[1].Edges()[0].CapUrn.String(), "embed") {
		t.Errorf("strand 1 should use embed cap, got %s", m.Strands()[1].Edges()[0].CapUrn)
	}
}

// TEST1157: Building from zero strands fails with NoCapabilitySteps.
func Test1157_FromStrandsEmptyInputFailsHard(t *testing.T) {
	registry := registryWith([]*cap.Cap{})
	_, err := FromStrands([]*planner.Strand{}, registry)
	if err == nil {
		t.Fatal("expected error for empty strands, got nil")
	}
	if err.Kind != ErrAbstractionNoCapabilitySteps {
		t.Errorf("expected ErrAbstractionNoCapabilitySteps, got %v", err.Kind)
	}
}

// TEST1158: Machine equivalence is strict about strand order and rejects reordered strands.
func Test1158_MachineIsEquivalentIsStrictPositional(t *testing.T) {
	registry := registryWith([]*cap.Cap{extractCapDef(), embedCapDef()})
	forward, err := FromStrands([]*planner.Strand{pdfToTxtStrand(), txtToVecStrand()}, registry)
	if err != nil {
		t.Fatal(err)
	}
	reversed, err := FromStrands([]*planner.Strand{txtToVecStrand(), pdfToTxtStrand()}, registry)
	if err != nil {
		t.Fatal(err)
	}
	if forward.IsEquivalent(reversed) {
		t.Error("swapping strand order must break strict equivalence")
	}
	if !forward.IsEquivalent(forward) {
		t.Error("a machine must be equivalent to itself")
	}
	if !reversed.IsEquivalent(reversed) {
		t.Error("a machine must be equivalent to itself")
	}
}

// TEST1159: MachineStrand equivalence accepts two separately built but structurally identical strands.
func Test1159_MachineStrandIsEquivalentWalksNodeBijection(t *testing.T) {
	registry := registryWith([]*cap.Cap{extractCapDef()})
	m1, err1 := FromStrand(pdfToTxtStrand(), registry)
	m2, err2 := FromStrand(pdfToTxtStrand(), registry)
	if err1 != nil || err2 != nil {
		t.Fatalf("unexpected error: %v %v", err1, err2)
	}
	if !m1.Strands()[0].IsEquivalent(m2.Strands()[0]) {
		t.Error("two MachineStrands built from the same planner strand must be equivalent")
	}

	// The same step over a more specific input: the nodes that stand for each
	// other hold different types, so the strands are different.
	scanned, err := FromStrand(strandFromSteps([]*planner.StrandStep{capStep(
		`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`,
		"extract",
		"media:document;ext=pdf;scanned",
		`media:txt;enc=utf8`,
	)}, "scanned pdf to txt"), registry)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if m1.Strands()[0].IsEquivalent(scanned.Strands()[0]) || scanned.Strands()[0].IsEquivalent(m1.Strands()[0]) {
		t.Error("strands whose nodes hold different types must not be equivalent")
	}
}

// ===================================================================
// Anchor computation tests
// ===================================================================

// TEST1160: Creating a MachineRun stores the canonical notation and starts in the pending state.
func Test1160_InputOutputAnchors(t *testing.T) {
	registry := registryWith([]*cap.Cap{extractCapDef()})
	m, err := FromStrand(pdfToTxtStrand(), registry)
	if err != nil {
		t.Fatal(err)
	}
	strand := m.Strands()[0]

	if len(strand.InputAnchorIds()) != 1 {
		t.Errorf("expected 1 input anchor, got %d", len(strand.InputAnchorIds()))
	}
	if len(strand.OutputAnchorIds()) != 1 {
		t.Errorf("expected 1 output anchor, got %d", len(strand.OutputAnchorIds()))
	}

	// Input anchor URN must be media:document;ext=pdf (the from_spec of the extract step).
	inputAnchors := strand.InputAnchors()
	if len(inputAnchors) != 1 || !containsStr(inputAnchors[0].String(), "pdf") {
		t.Errorf("expected input anchor to contain 'pdf', got %v", inputAnchors)
	}

	// Output anchor URN must be media:enc=utf8;ext=txt;plain-text (the to_spec).
	outputAnchors := strand.OutputAnchors()
	if len(outputAnchors) != 1 || !containsStr(outputAnchors[0].String(), "txt") {
		t.Errorf("expected output anchor to contain 'txt', got %v", outputAnchors)
	}
}

// ===================================================================
// IsLoop / ForEach tests
// ===================================================================

// TEST1169: A sequence-output cap feeding a scalar-input cap makes the resolved
// edge a per-item map (IsLoop), derived from cardinality — the single rule
// cap.NeedsForeach, which replaces the retired LOOP keyword. The
// scalar->sequence producer edge itself does not loop.
func Test1169_SequenceIntoScalarCapDerivesIsLoop(t *testing.T) {
	// Producer: scalar text -> SEQUENCE of items.
	splitter := buildCap(
		`cap:in="media:enc=utf8";split;out="media:item;enc=utf8"`,
		"split",
		[]string{"media:enc=utf8"},
		`media:item;enc=utf8`,
	)
	splitter.MainOutput().IsSequence = true
	// Consumer: scalar item -> scalar text.
	texter := buildCap(
		`cap:in="media:item;enc=utf8";t;out="media:enc=utf8"`,
		"t",
		[]string{"media:item;enc=utf8"},
		`media:enc=utf8`,
	)
	registry := registryWith([]*cap.Cap{splitter, texter})
	notation := `[split cap:in="media:enc=utf8";split;out="media:item;enc=utf8"]` +
		`[t cap:in="media:item;enc=utf8";t;out="media:enc=utf8"]` +
		`[a -> split -> items]` +
		`[items -> t -> b]`

	m, parseErr := ParseMachine(notation, registry)
	require.Nil(t, parseErr, "must parse")
	require.Equal(t, 1, m.StrandCount())
	strand := m.Strands()[0]
	require.Equal(t, 2, len(strand.Edges()))

	var splitEdge, tEdge *MachineEdge
	for _, e := range strand.Edges() {
		if containsStr(e.CapUrn.String(), "split") {
			splitEdge = e
		} else {
			tEdge = e
		}
	}
	require.NotNil(t, splitEdge, "split edge must be present")
	require.NotNil(t, tEdge, "t edge must be present")
	assert.False(t, splitEdge.IsLoop, "a scalar source feeding the sequence-producing cap must not map")
	assert.True(t, tEdge.IsLoop, "a sequence feeding a scalar-input cap must map per item (IsLoop)")
}

// TEST1170: Parsing and then serializing machine notation round-trips to the canonical form.
func Test1170_CollectIsElided(t *testing.T) {
	loopCap := buildCap(
		`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`,
		"extract",
		[]string{"media:document;ext=pdf"},
		`media:txt;enc=utf8`,
	)
	registry := registryWith([]*cap.Cap{loopCap})

	steps := []*planner.StrandStep{
		capStep(
			`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`,
			"extract",
			"media:document;ext=pdf",
			`media:txt;enc=utf8`,
		),
		{
			StepType: planner.StepTypeCollect,
			FromSpec: mediaUrn(`media:txt;enc=utf8`),
			ToSpec:   mediaUrn(`media:txt;enc=utf8`),
			MediaDef: mediaUrn(`media:txt;enc=utf8`),
		},
	}
	strand := strandFromSteps(steps, "extract then collect")
	m, err := FromStrand(strand, registry)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Strands()[0].Edges()) != 1 {
		t.Errorf("Collect must produce no edge; expected 1 edge total, got %d", len(m.Strands()[0].Edges()))
	}
}

// ===================================================================
// Parser tests
// ===================================================================

// TEST1163: Parsing one connected strand yields a single machine strand with both caps connected by the shared node.
func Test1163_ParseSingleStrandTwoCapsConnectedViaSharedNode(t *testing.T) {
	registry := pdfExtractEmbedRegistry()
	notation := `[extract cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"]` +
		`[embed cap:in="media:enc=utf8";embed;out="media:vec;record"]` +
		`[doc -> extract -> txt]` +
		`[txt -> embed -> vec]`

	m, parseErr := ParseMachine(notation, registry)
	if parseErr != nil {
		t.Fatalf("ParseMachine failed: %s", parseErr)
	}
	if m.StrandCount() != 1 {
		t.Fatalf("expected 1 strand (shared node 'txt' merges both wirings), got %d", m.StrandCount())
	}
	strand := m.Strands()[0]
	if len(strand.Edges()) != 2 {
		t.Fatalf("expected 2 edges in strand, got %d", len(strand.Edges()))
	}
	// The intermediate node must be the same NodeId for both edges.
	extractTarget := mainTarget(t, strand.Edges()[0])
	embedSource := strand.Edges()[1].Assignment[0].Source.Node
	if extractTarget != embedSource {
		t.Errorf("intermediate node 'txt' must be the same NodeId: mainTarget(t, extract)=%d, embed.source=%d",
			extractTarget, embedSource)
	}
}

// TEST1164: Parsing two disconnected strand definitions yields two separate machine strands.
func Test1164_ParseTwoDisconnectedStrandsYieldsTwoMachineStrands(t *testing.T) {
	convertA := buildCap(
		`cap:in="media:enc=utf8;fmt=json";convert-a;out="media:enc=utf8;fmt=csv"`,
		"convert_a",
		[]string{"media:enc=utf8;fmt=json"},
		"media:enc=utf8;fmt=csv",
	)
	convertB := buildCap(
		"cap:in=\"media:ext=html\";convert-b;out=\"media:ext=txt;plain-text\"",
		"convert_b",
		[]string{"media:ext=html"},
		"media:ext=txt;plain-text",
	)
	registry := registryWith([]*cap.Cap{convertA, convertB})

	notation := `[ca cap:in="media:enc=utf8;fmt=json";convert-a;out="media:enc=utf8;fmt=csv"]` +
		`[cb cap:in="media:ext=html";convert-b;out="media:ext=txt;plain-text"]` +
		`[input_a -> ca -> output_a]` +
		`[input_b -> cb -> output_b]`

	m, parseErr := ParseMachine(notation, registry)
	if parseErr != nil {
		t.Fatalf("ParseMachine failed: %s", parseErr)
	}
	if m.StrandCount() != 2 {
		t.Fatalf("two wirings sharing no nodes must produce 2 strands, got %d", m.StrandCount())
	}
	// Strand order is first-appearance order.
	if len(m.Strands()[0].Edges()) != 1 {
		t.Errorf("strand 0: expected 1 edge, got %d", len(m.Strands()[0].Edges()))
	}
	if len(m.Strands()[1].Edges()) != 1 {
		t.Errorf("strand 1: expected 1 edge, got %d", len(m.Strands()[1].Edges()))
	}
	// First strand uses the convert-a cap (marker), second uses convert-b.
	if !containsStr(m.Strands()[0].Edges()[0].CapUrn.String(), "convert-a") {
		t.Errorf("strand 0 should use convert-a, got %s", m.Strands()[0].Edges()[0].CapUrn)
	}
	if !containsStr(m.Strands()[1].Edges()[0].CapUrn.String(), "convert-b") {
		t.Errorf("strand 1 should use convert-b, got %s", m.Strands()[1].Edges()[0].CapUrn)
	}
}

// TEST1171: Empty machine notation is rejected as a syntax error.
func Test1171_ParseEmptyInputReturnsError(t *testing.T) {
	registry := registryWith([]*cap.Cap{})
	_, err := ParseMachine("   ", registry)
	if err == nil {
		t.Fatal("expected error for empty input")
	}
	if err.Syntax == nil || err.Syntax.Kind != ErrEmpty {
		t.Errorf("expected ErrEmpty syntax error, got %v", err)
	}
}

// TEST1136: parse_machine with an undefined cap alias raises MachineParseError wrapping MachineSyntaxError::UndefinedAlias. This pins the error path so an alias lookup failure is always surfaced as a syntax error (not a resolution error or a panic).
func Test1136_ParseMachineUndefinedAliasRaisesSyntaxError(t *testing.T) {
	registry := registryWith([]*cap.Cap{})
	notation := "[doc -> undefined_alias -> text]"
	_, err := ParseMachine(notation, registry)
	if err == nil {
		t.Fatal("expected error for undefined alias")
	}
	if err.Syntax == nil || err.Syntax.Kind != ErrUndefinedAlias {
		t.Errorf("undefined alias must produce a MachineParseError syntax UndefinedAlias, got %v", err)
	}
}

// Test0124_ParseHeadersWithNoWiringsReturnsNoEdgesError verifies the ErrNoEdges case.
func Test0124_ParseHeadersWithNoWiringsReturnsNoEdgesError(t *testing.T) {
	registry := registryWith([]*cap.Cap{extractCapDef()})
	notation := `[extract cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"]`
	_, err := ParseMachine(notation, registry)
	if err == nil {
		t.Fatal("expected error for headers with no wirings")
	}
	if err.Syntax == nil || err.Syntax.Kind != ErrNoEdges {
		t.Errorf("expected ErrNoEdges, got %v", err)
	}
}

// TEST1166: Duplicate header aliases are reported as syntax errors.
func Test1166_ParseDuplicateAliasReturnsError(t *testing.T) {
	registry := registryWith([]*cap.Cap{extractCapDef()})
	notation := `[extract cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"]` +
		`[extract cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"]` +
		`[doc -> extract -> txt]`
	_, err := ParseMachine(notation, registry)
	if err == nil {
		t.Fatal("expected error for duplicate alias")
	}
	if err.Syntax == nil || err.Syntax.Kind != ErrDuplicateAlias {
		t.Errorf("expected ErrDuplicateAlias, got %v", err)
	}
}

// TEST1167: Wiring that references an undefined alias is reported as a syntax error.
func Test1167_ParseUndefinedAliasReturnsError(t *testing.T) {
	registry := registryWith([]*cap.Cap{extractCapDef()})
	notation := `[doc -> no_such_cap -> txt]`
	_, err := ParseMachine(notation, registry)
	if err == nil {
		t.Fatal("expected error for undefined alias")
	}
	if err.Syntax == nil || err.Syntax.Kind != ErrUndefinedAlias {
		t.Errorf("expected ErrUndefinedAlias, got %v", err)
	}
}

// TEST1165: Parsing fails hard when a referenced cap is missing from the registry cache.
func Test1165_ParseUnknownCapInRegistryReturnsAbstractionError(t *testing.T) {
	// Empty registry — cap won't be found during resolution.
	registry := registryWith([]*cap.Cap{})
	notation := `[ex cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"]` +
		`[doc -> ex -> txt]`
	_, err := ParseMachine(notation, registry)
	if err == nil {
		t.Fatal("expected error for unknown cap in registry")
	}
	if err.Abstraction == nil || err.Abstraction.Kind != ErrAbstractionUnknownCap {
		t.Errorf("expected ErrAbstractionUnknownCap, got %v", err)
	}
}

// TEST1168: Parsing rejects node names that collide with declared cap aliases.
func Test1168_ParseNodeNameCollidesWithCapAlias(t *testing.T) {
	registry := registryWith([]*cap.Cap{extractCapDef()})
	// Node name 'extract' collides with cap alias 'extract'.
	notation := `[extract cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"]` +
		`[extract -> extract -> txt]`
	_, err := ParseMachine(notation, registry)
	if err == nil {
		t.Fatal("expected error for node-alias collision")
	}
	if err.Syntax == nil || err.Syntax.Kind != ErrNodeAliasCollision {
		t.Errorf("expected ErrNodeAliasCollision, got %v", err)
	}
}

// ===================================================================
// Serializer tests
// ===================================================================

// TEST1173: Serializing and reparsing a machine preserves strict machine equivalence.
func Test1173_ToMachineNotationRoundTrips(t *testing.T) {
	registry := pdfExtractEmbedRegistry()
	notation := `[extract cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"]` +
		`[embed cap:in="media:enc=utf8";embed;out="media:vec;record"]` +
		`[doc -> extract -> txt]` +
		`[txt -> embed -> vec]`

	m1, parseErr := ParseMachine(notation, registry)
	if parseErr != nil {
		t.Fatalf("first parse failed: %s", parseErr)
	}

	serialized := m1.ToMachineNotation()
	if serialized == "" {
		t.Fatal("ToMachineNotation returned empty string for non-empty machine")
	}

	m2, parseErr2 := ParseMachine(serialized, registry)
	if parseErr2 != nil {
		t.Fatalf("second parse (of serialized notation) failed: %s", parseErr2)
	}

	if !m1.IsEquivalent(m2) {
		t.Errorf("round-tripped machine is not equivalent to the original.\nOriginal: %s\nSerialized: %s",
			notation, serialized)
	}
}

// TEST1174: The line-based notation format round-trips back to the same machine.
func Test1174_LineBasedFormatRoundTripsToSameMachine(t *testing.T) {
	registry := pdfExtractEmbedRegistry()
	notation := `[extract cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"]` +
		`[embed cap:in="media:enc=utf8";embed;out="media:vec;record"]` +
		`[doc -> extract -> txt]` +
		`[txt -> embed -> vec]`

	m1, parseErr := ParseMachine(notation, registry)
	if parseErr != nil {
		t.Fatalf("first parse failed: %s", parseErr)
	}

	lineBased := m1.ToMachineNotationFormatted(NotationFormatLineBased)
	// Line-based form is one statement per line, with no enclosing brackets.
	if containsStr(lineBased, "[") {
		t.Fatalf("line-based form must not contain brackets, got: %s", lineBased)
	}

	m2, parseErr2 := ParseMachine(lineBased, registry)
	if parseErr2 != nil {
		t.Fatalf("line-based form must parse: %s", parseErr2)
	}
	if !m1.IsEquivalent(m2) {
		t.Errorf("line-based round-trip not equivalent.\nOriginal: %s\nLine-based: %s", notation, lineBased)
	}
}

// TEST1175: Serializing an empty machine produces an empty string.
func Test1175_EmptyMachineSerializesToEmpty(t *testing.T) {
	m := fromResolvedStrands(nil)
	if m.ToMachineNotation() != "" {
		t.Errorf("empty machine must serialize to empty string, got %q", m.ToMachineNotation())
	}
}

// TEST1172: Serializing a two-step strand emits the expected aliases and node names.
func Test1172_MachineStringRepr(t *testing.T) {
	registry := registryWith([]*cap.Cap{extractCapDef()})
	m, err := FromStrand(pdfToTxtStrand(), registry)
	if err != nil {
		t.Fatal(err)
	}
	s := m.String()
	if !containsStr(s, "1 strands") || !containsStr(s, "1 edges") {
		t.Errorf("unexpected String() output: %q", s)
	}
}

// ===================================================================
// IsEquivalent structural corner cases
// ===================================================================

// TEST1189: Strand resolution keeps canonical anchor ordering stable across equivalent inputs.
func Test1189_StrandEquivalenceWithDifferentNodeAllocationOrders(t *testing.T) {
	// Build two machines from identical strands — node allocation order is
	// deterministic but this confirms the bijection handles it correctly.
	registry := registryWith([]*cap.Cap{extractCapDef()})
	m1, _ := FromStrand(pdfToTxtStrand(), registry)
	m2, _ := FromStrand(pdfToTxtStrand(), registry)
	if !m1.IsEquivalent(m2) {
		t.Error("identical strands must be equivalent")
	}

	// A two-step chain: extract then embed.
	twoStepCap := buildCap(
		`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`,
		"extract",
		[]string{"media:document;ext=pdf"},
		`media:txt;enc=utf8`,
	)
	twoStepEmbed := buildCap(
		`cap:in="media:enc=utf8";embed;out="media:vec;record"`,
		"embed",
		[]string{"media:enc=utf8"},
		`media:vec;record`,
	)
	twoStepRegistry := registryWith([]*cap.Cap{twoStepCap, twoStepEmbed})

	twoStepStrand := strandFromSteps(
		[]*planner.StrandStep{
			capStep(`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`, "extract", "media:document;ext=pdf", `media:txt;enc=utf8`),
			capStep(`cap:in="media:enc=utf8";embed;out="media:vec;record"`, "embed", `media:txt;enc=utf8`, `media:vec;record`),
		},
		"extract then embed",
	)

	m3, err := FromStrand(twoStepStrand, twoStepRegistry)
	if err != nil {
		t.Fatal(err)
	}
	m4, err := FromStrand(twoStepStrand, twoStepRegistry)
	if err != nil {
		t.Fatal(err)
	}
	if !m3.IsEquivalent(m4) {
		t.Error("two-step strands built from identical input must be equivalent")
	}
}

// TEST1187: Strand resolution fails when a referenced cap is not found in the registry.
func Test1187_StrandNonEquivalenceDifferentCap(t *testing.T) {
	cap1 := buildCap("cap:in=\"media:document;ext=pdf\";extract;out=\"media:ext=txt;plain-text\"", "extract", []string{"media:document;ext=pdf"}, "media:ext=txt;plain-text")
	cap2 := buildCap("cap:in=\"media:document;ext=pdf\";convert;out=\"media:ext=txt;plain-text\"", "convert", []string{"media:document;ext=pdf"}, "media:ext=txt;plain-text")
	reg1 := registryWith([]*cap.Cap{cap1})
	reg2 := registryWith([]*cap.Cap{cap2})

	s1, err1 := FromStrand(
		strandFromSteps([]*planner.StrandStep{
			capStep("cap:in=\"media:document;ext=pdf\";extract;out=\"media:ext=txt;plain-text\"", "extract", "media:document;ext=pdf", "media:ext=txt;plain-text"),
		}, "s1"), reg1,
	)
	s2, err2 := FromStrand(
		strandFromSteps([]*planner.StrandStep{
			capStep("cap:in=\"media:document;ext=pdf\";convert;out=\"media:ext=txt;plain-text\"", "convert", "media:document;ext=pdf", "media:ext=txt;plain-text"),
		}, "s2"), reg2,
	)
	if err1 != nil || err2 != nil {
		t.Fatalf("unexpected errors: %v %v", err1, err2)
	}
	if s1.IsEquivalent(s2) {
		t.Error("strands with different cap URNs must not be equivalent")
	}
}

// TEST1119: Strand::knit returns a single-strand Machine via the new resolver. Smoke test the registry-threaded API end-to-end.
func Test1119_FromStrand_returns_single_strand_machine(t *testing.T) {
	c := buildCap(
		`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`,
		"Extract",
		[]string{"media:document;ext=pdf"},
		`media:txt;enc=utf8`,
	)
	registry := registryWith([]*cap.Cap{c})

	strand := strandFromSteps([]*planner.StrandStep{
		capStep(`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`, "Extract", "media:document;ext=pdf", `media:txt;enc=utf8`),
	}, "pdf to txt")

	machine, err := FromStrand(strand, registry)
	if err != nil {
		t.Fatalf("FromStrand must succeed: %v", err)
	}
	if machine.StrandCount() != 1 {
		t.Fatalf("expected 1 strand, got %d", machine.StrandCount())
	}
	if len(machine.Strands()[0].Edges()) != 1 {
		t.Fatalf("expected 1 edge, got %d", len(machine.Strands()[0].Edges()))
	}
}

// TEST1120: Strand::knit fails hard when the cap is not in the registry — the planner produces strands referencing caps that must be present in the cap registry's cache for resolution to succeed.
func Test1120_FromStrand_unknown_cap_fails_hard(t *testing.T) {
	registry := registryWith(nil) // empty registry — no caps

	strand := strandFromSteps([]*planner.StrandStep{
		capStep(`cap:in=media:pdf;ghost;out="media:txt;enc=utf8"`, "Ghost", "media:document;ext=pdf", `media:txt;enc=utf8`),
	}, "ghost strand")

	_, err := FromStrand(strand, registry)
	if err == nil {
		t.Fatal("FromStrand must fail when cap is not in registry")
	}
	if err.Kind != ErrAbstractionUnknownCap {
		t.Fatalf("expected ErrAbstractionUnknownCap, got %v", err.Kind)
	}
}

// TEST1147: MachineSyntaxError.Error() includes position and detail.
// invalidPolicyError must produce a message naming the step, the statement and what is wrong.
func Test1147_machine_syntax_error_display_is_specific(t *testing.T) {
	err := invalidPolicyError("fetch", 7, "unknown key 'tries'")
	msg := err.Error()
	if !containsStr(msg, "statement 7") {
		t.Errorf("error message must contain 'statement 7', got: %q", msg)
	}
	if !containsStr(msg, "invalid policy on step 'fetch'") || !containsStr(msg, "unknown key 'tries'") {
		t.Errorf("error message must name the step and the defect, got: %q", msg)
	}
}

// TEST1148: MachineParseError::from(MachineSyntaxError) preserves the syntax error variant
func Test1148_machine_parse_error_from_syntax_preserves_variant(t *testing.T) {
	syntaxErr := undefinedAliasError("extract")
	parseErr := syntaxParseError(syntaxErr)

	if parseErr.Syntax == nil {
		t.Fatal("Syntax field must be set")
	}
	if parseErr.Syntax.Kind != ErrUndefinedAlias {
		t.Fatalf("expected ErrUndefinedAlias, got %v", parseErr.Syntax.Kind)
	}
	if parseErr.Abstraction != nil {
		t.Fatal("Abstraction field must be nil")
	}
}

// TEST1149: MachineParseError::from(MachineAbstractionError) preserves the resolution error variant
func Test1149_machine_parse_error_from_resolution_preserves_variant(t *testing.T) {
	undecided := func(node string) UndecidedMember {
		return UndecidedMember{Node: node, SourceUrn: "media:enc=utf8", CouldBe: []string{"left", "right"}}
	}
	absErr := ambiguousNotationError(2, "cap:in=\"media:document;ext=pdf\";out=media:text",
		[]UndecidedMember{undecided("a"), undecided("")})
	parseErr := abstractionParseError(absErr)

	if parseErr.Abstraction == nil {
		t.Fatal("Abstraction field must be set")
	}
	// What it says is which members to name, and what each could be.
	said := parseErr.Error()
	wanted := "name them: 'a' (media:enc=utf8) could be left or right; a member of type 'media:enc=utf8' could be left or right"
	if !strings.HasSuffix(said, wanted) {
		t.Fatalf("the refusal must end with %q: %s", wanted, said)
	}
	if len(parseErr.Abstraction.Members) != 2 {
		t.Fatalf("the members are carried: %v", parseErr.Abstraction.Members)
	}
	if parseErr.Abstraction.Kind != ErrAbstractionAmbiguousMachineNotation {
		t.Fatalf("expected ErrAbstractionAmbiguousMachineNotation, got %v", parseErr.Abstraction.Kind)
	}
	if parseErr.Syntax != nil {
		t.Fatal("Syntax field must be nil")
	}
}

// TEST6700: Line-based notation format round-trips back to the same machine.
// ToMachineNotationFormatted(NotationFormatLineBased) must not contain '[', and
// re-parsing must yield an equivalent machine.
func Test6700_line_based_format_round_trips(t *testing.T) {
	registry := pdfExtractEmbedRegistry()

	strand := strandFromSteps([]*planner.StrandStep{
		capStep(`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`, "extract", "media:document;ext=pdf", `media:txt;enc=utf8`),
		capStep(`cap:in="media:enc=utf8";embed;out="media:vec;record"`, "embed", `media:txt;enc=utf8`, `media:vec;record`),
	}, "pdf to vec")

	m1, aerr := FromStrand(strand, registry)
	if aerr != nil {
		t.Fatalf("FromStrand failed: %v", aerr)
	}

	lineBased := m1.ToMachineNotationFormatted(NotationFormatLineBased)
	if containsStr(lineBased, "[") {
		t.Errorf("line-based form must not contain brackets, got: %q", lineBased)
	}

	m2, parseErr := FromString(lineBased, registry)
	if parseErr != nil {
		t.Fatalf("line-based form must parse: %v", parseErr)
	}
	if !m1.IsEquivalent(m2) {
		t.Error("line-based round-trip must yield equivalent machine")
	}

	// The multi-line form is the canonical statements, one bracketed
	// statement per line: joined without the newlines it is the canonical
	// text, and it reads back as the same machine.
	multiline := m1.ToMachineNotationMultiline()
	lines := strings.Split(multiline, "\n")
	if len(lines) != 4 {
		t.Fatalf("two headers and two wirings, one per line, got %d: %q", len(lines), multiline)
	}
	for _, line := range lines {
		if !strings.HasPrefix(line, "[") || !strings.HasSuffix(line, "]") {
			t.Errorf("every statement of the multi-line form is bracketed, got: %q", line)
		}
	}
	if joined := strings.Join(lines, ""); joined != m1.ToMachineNotation() {
		t.Errorf("the multi-line form is the canonical statements: %q", joined)
	}
	m3, parseErr := FromString(multiline, registry)
	if parseErr != nil {
		t.Fatalf("multi-line form must parse: %v", parseErr)
	}
	if !m1.IsEquivalent(m3) {
		t.Error("multi-line round-trip must yield equivalent machine")
	}
}

// TEST1178: One source is assigned to the single compatible cap argument.
func Test1178_match_single_source_picks_unique_arg(t *testing.T) {
	sources := []*urn.MediaUrn{mediaUrn("media:document;ext=pdf")}
	args := []*urn.MediaUrn{mediaUrn("media:document;ext=pdf")}
	pairs, err := matchSourcesToArgs(sources, make([]bool, len(sources)), args, make([]bool, len(args)), -1)
	require.Nil(t, err, "trivial single-source match must succeed")
	require.Equal(t, 1, len(pairs))
	assert.True(t, pairs[0].arg.IsEquivalent(mediaUrn("media:document;ext=pdf")), "arg must be media:document;ext=pdf")
	assert.True(t, pairs[0].source.IsEquivalent(mediaUrn("media:document;ext=pdf")), "source must be media:document;ext=pdf")
}

// TEST1179: Source-to-arg matching assigns a more specific source to a compatible general argument.
func Test1179_match_more_specific_source_assigned_to_general_arg(t *testing.T) {
	sources := []*urn.MediaUrn{mediaUrn("media:page;enc=utf8")}
	args := []*urn.MediaUrn{mediaUrn("media:enc=utf8")}
	pairs, err := matchSourcesToArgs(sources, make([]bool, len(sources)), args, make([]bool, len(args)), -1)
	require.Nil(t, err, "more-specific source must be matched to its arg")
	require.Equal(t, 1, len(pairs))
	assert.True(t, pairs[0].arg.IsEquivalent(mediaUrn("media:enc=utf8")), "arg must be media:enc=utf8")
	assert.True(t, pairs[0].source.IsEquivalent(mediaUrn("media:page;enc=utf8")), "source must be media:page;enc=utf8")
}

// TEST1180: Matching fails when a source does not conform to any cap input argument.
func Test1180_match_unmatched_source_fails_hard(t *testing.T) {
	sources := []*urn.MediaUrn{mediaUrn("media:numeric")}
	args := []*urn.MediaUrn{mediaUrn("media:enc=utf8")}
	_, failure := matchSourcesToArgs(sources, make([]bool, len(sources)), args, make([]bool, len(args)), -1)
	assert.Equal(t, &matchFailure{source: 0}, failure, "unmatched source must fail hard")

	// It is the source that fits nothing that is named, wherever it stands.
	sources = []*urn.MediaUrn{mediaUrn("media:enc=utf8;page"), mediaUrn("media:numeric")}
	args = []*urn.MediaUrn{mediaUrn("media:enc=utf8"), mediaUrn("media:enc=utf8;page")}
	_, failure = matchSourcesToArgs(sources, make([]bool, len(sources)), args, make([]bool, len(args)), -1)
	assert.Equal(t, &matchFailure{source: 1}, failure)
}

// TEST1181: matchSourcesToArgs disambiguates two sources by specificity.
func Test1181_match_two_sources_disambiguated_by_specificity(t *testing.T) {
	sources := []*urn.MediaUrn{mediaUrn("media:ext=png;image"), mediaUrn("media:model-spec;enc=utf8")}
	args := []*urn.MediaUrn{mediaUrn("media:ext=png;image"), mediaUrn("media:enc=utf8")}
	pairs, err := matchSourcesToArgs(sources, make([]bool, len(sources)), args, make([]bool, len(args)), -1)
	require.Nil(t, err, "two sources disambiguated by specificity must succeed")
	require.Equal(t, 2, len(pairs))

	foundImage, foundText := false, false
	for _, pair := range pairs {
		arg, src := pair.arg, pair.source
		if arg.IsEquivalent(mediaUrn("media:ext=png;image")) {
			assert.True(t, src.IsEquivalent(mediaUrn("media:ext=png;image")))
			foundImage = true
		} else if arg.IsEquivalent(mediaUrn("media:enc=utf8")) {
			assert.True(t, src.IsEquivalent(mediaUrn("media:model-spec;enc=utf8")))
			foundText = true
		}
	}
	assert.True(t, foundImage && foundText, "both arg slots must be assigned")

	// The pairs come by arg URN — its parts, not its text — whatever order
	// the sources stand in.
	for _, ordered := range [][]*urn.MediaUrn{sources, {sources[1], sources[0]}} {
		pairs, err := matchSourcesToArgs(ordered, make([]bool, len(ordered)), args, make([]bool, len(args)), -1)
		require.Nil(t, err)
		require.Len(t, pairs, 2)
		assert.Negative(t, pairs[0].arg.Compare(pairs[1].arg))
	}
	fileThings := []*urn.MediaUrn{mediaUrn("media:file-path"), mediaUrn("media:file;sample")}
	byParts, err := matchSourcesToArgs(fileThings, make([]bool, 2), fileThings, make([]bool, 2), -1)
	require.Nil(t, err)
	require.Len(t, byParts, 2)
	assert.Equal(t, mediaUrn("media:file;sample").String(), byParts[0].arg.String())
	assert.Equal(t, mediaUrn("media:file-path").String(), byParts[1].arg.String())

	// One source that fits two args takes the one it is closest to, whichever
	// of the two is tried first.
	page := []*urn.MediaUrn{mediaUrn("media:enc=utf8;page")}
	general, exact := mediaUrn("media:enc=utf8"), mediaUrn("media:enc=utf8;page")
	for _, either := range [][]*urn.MediaUrn{{general, exact}, {exact, general}} {
		pairs, err = matchSourcesToArgs(page, make([]bool, 1), either, make([]bool, 2), -1)
		require.Nil(t, err)
		require.Len(t, pairs, 1)
		assert.True(t, pairs[0].arg.IsEquivalent(exact), "the exact arg, not the general one: %s", pairs[0].arg)
	}
}

// TEST1182: Matching fails as ambiguous when two sources can be swapped at equal minimum cost.
func Test1182_match_ambiguous_when_two_sources_could_swap(t *testing.T) {
	text := mediaUrn("media:enc=utf8")
	sources := []*urn.MediaUrn{text, text}
	args := []*urn.MediaUrn{text, text}
	// Both are left open, and each could go to either arg.
	_, failure := matchSourcesToArgs(sources, make([]bool, len(sources)), args, make([]bool, len(args)), -1)
	assert.Equal(t, &matchFailure{ambiguous: true, undecided: []undecidedSource{
		{source: 0, args: []int{0, 1}}, {source: 1, args: []int{0, 1}},
	}}, failure, "ambiguous matching must fail hard")

	// Only the sources the tie is about are named: a third that fits one arg
	// alone is decided, whatever the other two do.
	number := mediaUrn("media:numeric")
	sources = []*urn.MediaUrn{text, number, text}
	args = []*urn.MediaUrn{text, text, number}
	_, failure = matchSourcesToArgs(sources, make([]bool, len(sources)), args, make([]bool, len(args)), -1)
	assert.Equal(t, &matchFailure{ambiguous: true, undecided: []undecidedSource{
		{source: 0, args: []int{0, 1}}, {source: 2, args: []int{0, 1}},
	}}, failure)
}

// TEST1183: Matching fails when more sources are provided than the cap has input arguments.
func Test1183_match_more_sources_than_args_fails_hard(t *testing.T) {
	sources := []*urn.MediaUrn{mediaUrn("media:document;ext=pdf"), mediaUrn("media:document;ext=pdf"), mediaUrn("media:document;ext=pdf")}
	args := []*urn.MediaUrn{mediaUrn("media:document;ext=pdf"), mediaUrn("media:document;ext=pdf")}
	// Every source has somewhere to go and one of them must go without: the
	// first stands for it.
	_, failure := matchSourcesToArgs(sources, make([]bool, len(sources)), args, make([]bool, len(args)), -1)
	assert.Equal(t, &matchFailure{source: 0}, failure, "more sources than args must fail hard")

	// Where one of them fits nothing at all, that is the one named.
	sources[1] = mediaUrn("media:numeric")
	_, failure = matchSourcesToArgs(sources, make([]bool, len(sources)), args, make([]bool, len(args)), -1)
	assert.Equal(t, &matchFailure{source: 1}, failure)
}

// TEST7217: a node a step gives is read complete when it is bound: a JSON
// record, which does not mention `list`, binds to an input that refuses lists,
// at a distance below zero, and is preferred to an input that takes any text.
// The same type written for an input of the machine is a type, which may be a
// list, and binds to neither.
//
// Binding cost is spec(source) − spec(arg), and may be negative: clamping it at
// zero, or making it an unsigned or expected cost, ties args that are not tied.
// It is kept so this path is not taken again (tagged-urn formal,
// binding_cost_is_signed).
func Test7217_a_given_node_binds_by_satisfaction_at_a_negative_distance(t *testing.T) {
	record := mediaUrn("media:enc=utf8;ext=json;fmt=json;record")
	noList := mediaUrn("media:enc=utf8;fmt=json;record;!list")
	text := mediaUrn("media:enc=utf8")
	assert.Less(t, record.Specificity(), noList.Specificity(), "the distance is below zero")

	sources := []*urn.MediaUrn{record}
	for _, args := range [][]*urn.MediaUrn{{noList, text}, {text, noList}} {
		pairs, failure := matchSourcesToArgs(sources, []bool{true}, args, []bool{false, false}, -1)
		require.Nil(t, failure, "a given record binds to the closest input it satisfies")
		require.Len(t, pairs, 1)
		assert.True(t, pairs[0].arg.IsEquivalent(noList), "bound to %s", pairs[0].arg)
	}
	_, failure := matchSourcesToArgs(sources, []bool{false}, []*urn.MediaUrn{noList}, []bool{false}, -1)
	assert.Equal(t, &matchFailure{source: 0}, failure)

	// Through the resolver: a step that gives the record feeds one whose input
	// refuses lists.
	makeRecord := `cap:in="media:enc=utf8";make-record;out="media:enc=utf8;ext=json;fmt=json;record"`
	toYaml := `cap:in="media:enc=utf8;fmt=json;record;!list";to-yaml;out="media:enc=utf8;fmt=yaml;record"`
	registry := registryWith([]*cap.Cap{
		buildCap(makeRecord, "make", []string{"media:enc=utf8"}, "media:enc=utf8;ext=json;fmt=json;record"),
		buildCap(toYaml, "to yaml", []string{"media:enc=utf8;fmt=json;record;!list"}, "media:enc=utf8;fmt=yaml;record"),
	})
	wiring := func(token, capUrn string, source, target NodeId) preInternedWiring {
		return preInternedWiring{
			tokenId:       mustStepToken(t, token),
			capUrn:        capUrnVal(capUrn),
			sourceNodeIds: []NodeId{source},
			targets:       []wiringTarget{{node: target}},
		}
	}
	yaml := mediaUrn("media:enc=utf8;fmt=yaml;record")
	strand, err := resolvePreInterned(
		[]*urn.MediaUrn{text, record, yaml},
		nil,
		[]preInternedWiring{wiring("tok-1", makeRecord, 0, 1), wiring("tok-2", toYaml, 1, 2)},
		registry, 0)
	require.Nil(t, err, "the given record feeds the step that refuses lists")
	assert.Len(t, strand.Edges(), 2)

	// The record as an input of the machine: a type, which may be a list.
	_, err = resolvePreInterned(
		[]*urn.MediaUrn{record, yaml},
		nil,
		[]preInternedWiring{wiring("tok-3", toYaml, 0, 1)},
		registry, 0)
	require.NotNil(t, err)
	assert.Equal(t, ErrAbstractionUnmatchedSourceInCapArgs, err.Kind)
}

// jsonToYaml is JSON to YAML as the fabric publishes it: a patch that keeps the
// shape it is given and gives content, not a file.
const jsonToYaml = `cap:convert-format;effect=patch;in="media:enc=utf8;fmt=json";json-to-yaml;out="media:enc=utf8;!ext;fmt=yaml"`

// TEST7244: a machine read back from its text types a patch step's nodes by
// what the step gives: JSON to YAML then a save that takes a YAML list of
// records types the node between them a YAML list of records, content and no
// file, and the input of the machine a JSON list of records.
func Test7244_a_patch_steps_nodes_are_typed_by_what_it_gives_when_read_back(t *testing.T) {
	save := `cap:in="media:enc=utf8;fmt=yaml;list;record;!ext";out="media:enc=utf8;ext=yaml;fmt=yaml;list;record";save-as-yaml`
	registry := registryWith([]*cap.Cap{
		buildCap(jsonToYaml, "json to yaml", []string{"media:enc=utf8;fmt=json"}, "media:enc=utf8;!ext;fmt=yaml"),
		buildCap(save, "save as yaml list of records", []string{"media:enc=utf8;fmt=yaml;list;record;!ext"}, "media:enc=utf8;ext=yaml;fmt=yaml;list;record"),
	})
	text := "[to_yaml " + jsonToYaml + "][save " + save + "][json -> to_yaml -> yaml][yaml -> save -> file]"
	machine, err := ParseMachine(text, registry)
	require.Nil(t, err, "the machine reads back")
	strand := machine.Strands()[0]
	inputs := strand.InputAnchors()
	require.Len(t, inputs, 1)
	assert.True(t, inputs[0].IsEquivalent(mediaUrn("media:enc=utf8;fmt=json;list;record")), "the input is %s", inputs[0])
	var middle *urn.MediaUrn
	for _, edge := range strand.Edges() {
		if edge.CapUrn.IsEquivalent(capUrnVal(jsonToYaml)) {
			middle = strand.NodeUrn(edge.Outputs[0].Node)
		}
	}
	require.NotNil(t, middle, "the patch is a step")
	assert.True(t, middle.IsEquivalent(mediaUrn("media:enc=utf8;!ext;fmt=yaml;list;record")), "the node between the steps is %s", middle)
}

// TEST7245: what a patch gives a complete thing is a complete thing: a JSON
// record a step gives, converted to YAML, is a YAML record and no list, and
// feeds a save that takes a record and refuses lists, whether the machine is
// read from text or is the strand a plan found.
func Test7245_a_patch_of_a_complete_thing_is_a_complete_thing(t *testing.T) {
	makeRecord := `cap:in="media:enc=utf8";make-record;out="media:enc=utf8;fmt=json;record"`
	save := `cap:in="media:enc=utf8;fmt=yaml;!list;record;!ext";out="media:enc=utf8;ext=yaml;fmt=yaml;record";save-as-yaml`
	registry := registryWith([]*cap.Cap{
		buildCap(makeRecord, "make a record", []string{"media:enc=utf8"}, "media:enc=utf8;fmt=json;record"),
		buildCap(jsonToYaml, "json to yaml", []string{"media:enc=utf8;fmt=json"}, "media:enc=utf8;!ext;fmt=yaml"),
		buildCap(save, "save as yaml record", []string{"media:enc=utf8;fmt=yaml;!list;record;!ext"}, "media:enc=utf8;ext=yaml;fmt=yaml;record"),
	})
	text := "[make " + makeRecord + "][to_yaml " + jsonToYaml + "][save " + save + "]" +
		"[text -> make -> json][json -> to_yaml -> yaml][yaml -> save -> file]"
	machine, err := ParseMachine(text, registry)
	require.Nil(t, err, "the YAML record feeds the save")
	assert.Len(t, machine.Strands()[0].Edges(), 3)

	yamlRecord := "media:enc=utf8;!ext;fmt=yaml;record"
	strand := strandFromSteps([]*planner.StrandStep{
		capStep(makeRecord, "make a record", "media:enc=utf8", "media:enc=utf8;fmt=json;record"),
		capStep(jsonToYaml, "json to yaml", "media:enc=utf8;fmt=json;record", yamlRecord),
		capStep(save, "save as yaml record", yamlRecord, "media:enc=utf8;ext=yaml;fmt=yaml;record"),
	}, "text to a YAML record file")
	resolved, resolveErr := resolveStrand(strand, registry, 0)
	require.Nil(t, resolveErr, "the planned YAML record feeds the save")
	assert.Len(t, resolved.Edges(), 3)
}

// TEST1184: Resolving a strand with one cap produces one resolved machine edge.
func Test1184_resolve_strand_single_cap_produces_one_edge(t *testing.T) {
	c := buildCap(
		`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`,
		"extract",
		[]string{"media:document;ext=pdf"},
		`media:txt;enc=utf8`,
	)
	registry := registryWith([]*cap.Cap{c})
	strand := strandFromSteps([]*planner.StrandStep{
		capStep(`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`, "extract", "media:document;ext=pdf", `media:txt;enc=utf8`),
	}, "pdf to txt")

	resolved, err := resolveStrand(strand, registry, 0)
	require.Nil(t, err, "must resolve")
	require.Equal(t, 1, len(resolved.Edges()))
	require.Equal(t, 1, len(resolved.Edges()[0].Assignment))

	binding := resolved.Edges()[0].Assignment[0]
	assert.True(t, binding.CapArgMediaUrn.IsEquivalent(mediaUrn("media:document;ext=pdf")))
	srcUrn := resolved.NodeUrn(binding.Source.Node)
	assert.True(t, srcUrn.IsEquivalent(mediaUrn("media:document;ext=pdf")))

	inputs := resolved.InputAnchors()
	outputs := resolved.OutputAnchors()
	require.Equal(t, 1, len(inputs))
	require.Equal(t, 1, len(outputs))
	assert.True(t, inputs[0].IsEquivalent(mediaUrn("media:document;ext=pdf")))
	assert.True(t, outputs[0].IsEquivalent(mediaUrn(`media:txt;enc=utf8`)))
}

// TEST1185: Resolving a chained strand reuses the intermediate node between adjacent caps.
func Test1185_resolve_strand_chained_caps_share_intermediate_node(t *testing.T) {
	registry := pdfExtractEmbedRegistry()
	strand := strandFromSteps([]*planner.StrandStep{
		capStep(`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`, "extract", "media:document;ext=pdf", `media:txt;enc=utf8`),
		capStep(`cap:in="media:enc=utf8";embed;out="media:vec;record"`, "embed", `media:txt;enc=utf8`, `media:vec;record`),
	}, "pdf to vec")

	resolved, err := resolveStrand(strand, registry, 0)
	require.Nil(t, err)
	require.Equal(t, 2, len(resolved.Edges()))
	assert.Equal(t, 3, len(resolved.Nodes()),
		"three distinct data positions: pdf, enc=utf8;ext=txt, vec;record")

	// Intermediate node must be shared between extract's target and embed's source.
	extractTarget := mainTarget(t, resolved.Edges()[0])
	embedSource := resolved.Edges()[1].Assignment[0].Source.Node
	assert.Equal(t, extractTarget, embedSource,
		"intermediate data position must be one shared NodeId")

	inputs := resolved.InputAnchors()
	outputs := resolved.OutputAnchors()
	require.Equal(t, 1, len(inputs))
	require.Equal(t, 1, len(outputs))
	assert.True(t, inputs[0].IsEquivalent(mediaUrn("media:document;ext=pdf")))
	assert.True(t, outputs[0].IsEquivalent(mediaUrn(`media:vec;record`)))
}

// TEST1186: Resolving a strand with ForEach marks the following cap edge as a loop.
// IsLoop is derived from cardinality: disbind produces a SEQUENCE of pages, and
// make_decision consumes a scalar page, so make_decision's edge maps per item.
// Collect at the end is elided.
func Test1186_resolve_strand_foreach_marks_following_cap_as_loop(t *testing.T) {
	disbind := buildCap(
		`cap:in="media:document;ext=pdf";disbind;out="media:page;enc=utf8"`,
		"disbind",
		[]string{"media:document;ext=pdf"},
		`media:page;enc=utf8`,
	)
	disbind.MainOutput().IsSequence = true
	makeDecision := buildCap(
		`cap:in="media:enc=utf8";make-decision;out="media:decision;enc=utf8;fmt=json;record"`,
		"make_decision",
		[]string{"media:enc=utf8"},
		`media:decision;enc=utf8;fmt=json;record`,
	)
	registry := registryWith([]*cap.Cap{disbind, makeDecision})

	strand := strandFromSteps([]*planner.StrandStep{
		capStep(`cap:in="media:document;ext=pdf";disbind;out="media:page;enc=utf8"`, "disbind", "media:document;ext=pdf", `media:page;enc=utf8`),
		foreachStep(`media:page;enc=utf8`),
		capStep(`cap:in="media:enc=utf8";make-decision;out="media:decision;enc=utf8;fmt=json;record"`, "make_decision", `media:enc=utf8`, `media:decision;enc=utf8;fmt=json;record`),
		collectStep(`media:decision;enc=utf8;fmt=json;record`),
	}, "disbind+foreach+make_decision")

	resolved, err := resolveStrand(strand, registry, 0)
	require.Nil(t, err)
	require.Equal(t, 2, len(resolved.Edges()))

	var disbindEdge, decisionEdge *MachineEdge
	for _, e := range resolved.Edges() {
		s := e.CapUrn.String()
		if containsStr(s, "disbind") {
			disbindEdge = e
		} else if containsStr(s, "make-decision") {
			decisionEdge = e
		}
	}
	require.NotNil(t, disbindEdge, "disbind edge must be present")
	require.NotNil(t, decisionEdge, "make-decision edge must be present")
	assert.False(t, disbindEdge.IsLoop, "disbind is not in a loop")
	assert.True(t, decisionEdge.IsLoop, "make-decision is inside ForEach")

	// Intermediate node is shared (positional interning).
	disbindTarget := mainTarget(t, disbindEdge)
	decisionSource := decisionEdge.Assignment[0].Source.Node
	assert.Equal(t, disbindTarget, decisionSource,
		"disbind target and make_decision source must share the same NodeId (positional interning)")
	assert.True(t, resolved.NodeUrn(disbindTarget).IsEquivalent(mediaUrn(`media:page;enc=utf8`)),
		"shared node URN must be the more-specific media:page;enc=utf8")
}

// TEST1188: Strand resolution fails when the strand contains no capability steps.
func Test1188_resolve_strand_no_cap_steps_fails_hard(t *testing.T) {
	registry := registryWith(nil)
	strand := strandFromSteps([]*planner.StrandStep{
		foreachStep("media:document;ext=pdf"),
		collectStep("media:document;ext=pdf"),
	}, "no caps at all")

	_, err := resolveStrand(strand, registry, 0)
	require.NotNil(t, err, "no cap steps must fail hard")
	assert.Equal(t, ErrAbstractionNoCapabilitySteps, err.Kind)
}

// TEST1190: resolveStrand with inverse format converters produces 3 distinct nodes, no cycle.
func Test1190_resolve_strand_inverse_format_converters_no_cycle(t *testing.T) {
	toInt := buildCap(
		`cap:in="media:numeric";coerce-int;out="media:integer;numeric"`,
		"coerce_int",
		[]string{`media:numeric`},
		`media:integer;numeric`,
	)
	toNum := buildCap(
		`cap:in="media:integer;numeric";coerce-num;out="media:numeric"`,
		"coerce_num",
		[]string{`media:integer;numeric`},
		`media:numeric`,
	)
	registry := registryWith([]*cap.Cap{toInt, toNum})

	strand := strandFromSteps([]*planner.StrandStep{
		capStep(`cap:in="media:numeric";coerce-int;out="media:integer;numeric"`, "coerce_int", `media:numeric`, `media:integer;numeric`),
		capStep(`cap:in="media:integer;numeric";coerce-num;out="media:numeric"`, "coerce_num", `media:integer;numeric`, `media:numeric`),
	}, "round-trip numeric coercion")

	resolved, err := resolveStrand(strand, registry, 0)
	require.Nil(t, err,
		"inverse format converters must resolve without cycle under positional interning")
	assert.Equal(t, 3, len(resolved.Nodes()),
		"three distinct data positions: input, intermediate, output")
	assert.Equal(t, 2, len(resolved.Edges()))

	intTarget := mainTarget(t, resolved.Edges()[0])
	numSource := resolved.Edges()[1].Assignment[0].Source.Node
	assert.Equal(t, intTarget, numSource, "intermediate node must be shared")
}

// TEST1191: Disbinding a PDF with a file-path slot preserves the expected identity of the slot binding.
func Test1191_resolve_strand_disbind_pdf_with_file_path_slot_identity(t *testing.T) {
	// The disbind cap declares `media:file-path;enc=utf8` as the slot identity
	// (CapArg.MediaUrn) but its stdin source is `media:document;ext=pdf`. The resolver must
	// match the wiring's `media:document;ext=pdf` source against the stdin URN, then record
	// `media:file-path;enc=utf8` as the binding's CapArgMediaUrn.
	filePathSlot := "media:file-path;enc=utf8"
	stdinUrn := "media:document;ext=pdf"
	disbind := &cap.Cap{
		Urn:     capUrnVal(`cap:in="media:document;ext=pdf";disbind;out="media:page;enc=utf8"`),
		Title:   "disbind",
		Aliases: []string{"disbind"},
		Args: []cap.CapArg{
			cap.NewCapArg(filePathSlot, "input", true, []cap.ArgSource{{Stdin: &stdinUrn}}),
		},
		Outputs: []cap.CapOutput{*cap.NewCapOutput(`media:page;enc=utf8`, "output", "pages")},
	}
	registry := registryWith([]*cap.Cap{disbind})

	strand := strandFromSteps([]*planner.StrandStep{
		capStep(`cap:in="media:document;ext=pdf";disbind;out="media:page;enc=utf8"`, "disbind", "media:document;ext=pdf", `media:page;enc=utf8`),
	}, "pdf to pages")

	resolved, err := resolveStrand(strand, registry, 0)
	require.Nil(t, err,
		"disbind strand must resolve via stdin URN matching, not slot identity")
	require.Equal(t, 1, len(resolved.Edges()))

	binding := resolved.Edges()[0].Assignment[0]
	// Binding's CapArgMediaUrn must be the slot identity (media:enc=utf8;file-path).
	assert.True(t, binding.CapArgMediaUrn.IsEquivalent(mediaUrn("media:file-path;enc=utf8")),
		"binding cap_arg_media_urn must be the slot identity, got: %s", binding.CapArgMediaUrn)
	// Source node must be media:document;ext=pdf.
	sourceUrn := resolved.NodeUrn(binding.Source.Node)
	assert.True(t, sourceUrn.IsEquivalent(mediaUrn("media:document;ext=pdf")),
		"source node URN must be media:document;ext=pdf (the data-type URN), got: %s", sourceUrn)
}

// TEST1138: EdgeAssignmentBinding list is sorted by CapArgMediaUrn for canonical
// form. A two-source cap whose args are added in reverse-alphabetical order
// must still produce bindings sorted alphabetically by CapArgMediaUrn,
// enabling canonical comparison regardless of creation order.
func Test1138_assignment_bindings_are_sorted_by_cap_arg_media_urn(t *testing.T) {
	// Cap with two stdin args: enc=utf8 (later alphabetically) and pdf
	// (earlier). Args are listed in reverse order so the test fails if
	// sorting is skipped.
	mergeCap := buildCap(
		`cap:in="media:document;ext=pdf";merge;out="media:txt;enc=utf8"`,
		"merge",
		[]string{"media:enc=utf8", "media:document;ext=pdf"},
		`media:txt;enc=utf8`,
	)
	registry := registryWith([]*cap.Cap{mergeCap})

	// Pre-interned nodes: 0=pdf, 1=enc=utf8, 2=enc=utf8;txt (output)
	nodes := []*urn.MediaUrn{
		mediaUrn("media:document;ext=pdf"),
		mediaUrn("media:enc=utf8"),
		mediaUrn(`media:txt;enc=utf8`),
	}
	mergeCapUrn := capUrnVal(`cap:in="media:document;ext=pdf";merge;out="media:txt;enc=utf8"`)
	wirings := []preInternedWiring{
		{
			tokenId:       mustStepToken(t, "tok-1"),
			capUrn:        mergeCapUrn,
			sourceNodeIds: []NodeId{0, 1}, // pdf first, enc=utf8 second
			targets:       []wiringTarget{{node: 2}},
		},
	}

	strand, err := resolvePreInterned(nodes, nil, wirings, registry, 0)
	require.Nil(t, err)
	require.Equal(t, 1, len(strand.Edges()))

	bindings := strand.Edges()[0].Assignment
	require.Equal(t, 2, len(bindings))

	slotUrns := make([]string, len(bindings))
	for i, b := range bindings {
		slotUrns[i] = b.CapArgMediaUrn.String()
	}
	sorted := make([]string, len(slotUrns))
	copy(sorted, slotUrns)
	sort.Strings(sorted)
	assert.Equal(t, sorted, slotUrns, "bindings must be sorted by CapArgMediaUrn")
}

// TEST1176: ToRenderPayloadJSON for a populated machine includes strand with
// nodes, edges, input_anchor_nodes, and output_anchor_nodes, and the title of
// every node and step; a title that is not cached is refused, never made up
// from a URN.
func Test1176_render_payload_json_includes_strand_with_anchors(t *testing.T) {
	registry := pdfExtractEmbedRegistry()

	strand := strandFromSteps([]*planner.StrandStep{
		capStep(`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`, "extract", "media:document;ext=pdf", `media:txt;enc=utf8`),
		capStep(`cap:in="media:enc=utf8";embed;out="media:vec;record"`, "embed", `media:txt;enc=utf8`, `media:vec;record`),
	}, "pdf to vec")

	m, aerr := FromStrand(strand, registry)
	if aerr != nil {
		t.Fatalf("FromStrand failed: %v", aerr)
	}

	// No media definition is cached: there is no title for the first node.
	_, untitled := m.ToRenderPayloadJSON(registry)
	if untitled == nil || untitled.Kind != ErrAbstractionUncachedMediaDef {
		t.Fatalf("a node with no cached media definition must be refused, got %v", untitled)
	}
	if err := registry.AddSpec(media.StoredMediaDef{Urn: "media:document;ext=pdf", MediaType: "application/pdf", Title: "PDF"}); err != nil {
		panic(err)
	}
	if err := registry.AddSpec(media.StoredMediaDef{Urn: "media:txt;enc=utf8", MediaType: "text/plain", Title: "Plain Text"}); err != nil {
		panic(err)
	}
	if err := registry.AddSpec(media.StoredMediaDef{Urn: "media:vec;record", MediaType: "application/json", Title: "Vector"}); err != nil {
		panic(err)
	}
	payload, perr := m.ToRenderPayloadJSON(registry)
	if perr != nil {
		t.Fatalf("every title is cached: %v", perr)
	}
	for _, title := range []string{`"title":"PDF"`, `"title":"Plain Text"`, `"title":"Vector"`, `"title":"extract"`, `"title":"embed"`} {
		if !containsStr(payload, title) {
			t.Errorf("payload must carry %s, got: %q", title, payload)
		}
	}
	// A cap with no cached definition has no title either.
	noCaps := fabric.NewForTest()
	for _, urn := range []string{"media:document;ext=pdf", "media:txt;enc=utf8", "media:vec;record"} {
		if err := noCaps.AddSpec(media.StoredMediaDef{Urn: urn, MediaType: "application/json", Title: urn}); err != nil {
			panic(err)
		}
	}
	if _, uncached := m.ToRenderPayloadJSON(noCaps); uncached == nil || uncached.Kind != ErrAbstractionUncachedCap {
		t.Fatalf("a step with no cached cap definition must be refused, got %v", uncached)
	}

	if !containsStr(payload, `{"strands":[`) {
		t.Errorf("payload must start with strands array, got: %q", payload)
	}
	if !containsStr(payload, `"nodes":[`) {
		t.Errorf("payload must contain nodes, got: %q", payload)
	}
	if !containsStr(payload, `"edges":[`) {
		t.Errorf("payload must contain edges, got: %q", payload)
	}
	if !containsStr(payload, `"input_anchor_nodes":[`) {
		t.Errorf("payload must contain input_anchor_nodes, got: %q", payload)
	}
	if !containsStr(payload, `"output_anchor_nodes":[`) {
		t.Errorf("payload must contain output_anchor_nodes, got: %q", payload)
	}
	if !containsStr(payload, "extract") {
		t.Errorf("payload must contain extract cap URN, got: %q", payload)
	}
	if !containsStr(payload, "embed") {
		t.Errorf("payload must contain embed cap URN, got: %q", payload)
	}
}

// TEST1177: Rendering payload JSON for an empty machine emits an empty strands array.
func Test1177_render_payload_for_empty_machine_has_empty_strands_array(t *testing.T) {
	m := fromResolvedStrands(nil)
	payload, perr := m.ToRenderPayloadJSON(fabric.NewForTest())
	if perr != nil || payload != `{"strands":[]}` {
		t.Errorf("empty machine must produce {\"strands\":[]}, got: %q", payload)
	}
}

// TEST1308: A wiring set that feeds a cap's output back into an ancestor forms a cycle and must fail hard with CyclicMachineStrand carrying the strand index. Cycle: node 0 → cap A → node 1 → cap B → node 0.
func Test1308_CyclicStrandFailsHard(t *testing.T) {
	urnA := `cap:in="media:document;ext=pdf";op-a;out="media:enc=utf8;ext=txt;plain-text"`
	urnB := `cap:in="media:enc=utf8;ext=txt;plain-text";op-b;out="media:document;ext=pdf"`
	capA := buildCap(urnA, "op_a", []string{"media:document;ext=pdf"}, "media:enc=utf8;ext=txt;plain-text")
	capB := buildCap(urnB, "op_b", []string{"media:enc=utf8;ext=txt;plain-text"}, "media:document;ext=pdf")
	registry := registryWith([]*cap.Cap{capA, capB})

	nodes := []*urn.MediaUrn{mediaUrn("media:document;ext=pdf"), mediaUrn("media:enc=utf8;ext=txt;plain-text")}
	// node 0 -> cap_a -> node 1  and  node 1 -> cap_b -> node 0 (cycle)
	wirings := []preInternedWiring{
		{
			tokenId:       mustStepToken(t, "tok-2"),
			capUrn:        capUrnVal(urnA),
			sourceNodeIds: []NodeId{0},
			targets:       []wiringTarget{{node: 1}},
		},
		{
			tokenId:       mustStepToken(t, "tok-3"),
			capUrn:        capUrnVal(urnB),
			sourceNodeIds: []NodeId{1},
			targets:       []wiringTarget{{node: 0}},
		},
	}

	_, err := resolvePreInterned(nodes, nil, wirings, registry, 5)
	if err == nil {
		t.Fatal("expected CyclicMachineStrand error, got nil")
	}
	if err.Kind != ErrAbstractionCyclicMachineStrand {
		t.Fatalf("expected ErrAbstractionCyclicMachineStrand, got %v", err)
	}
	if err.StrandIndex == nil || *err.StrandIndex != 5 {
		t.Fatalf("expected strand_index 5, got %v", err.StrandIndex)
	}
}

// TEST12836: a strand's steps name where each input comes from. A strand's own
// input, taken by two steps, is one node holding the narrower type either
// declares for it; a step that names a producer no step of the strand is makes
// the strand disconnected, and is refused.
func Test12836_a_strand_input_is_one_node_and_a_missing_producer_is_refused(t *testing.T) {
	const (
		looseUrn = `cap:in="media:enc=utf8";count;out="media:count;numeric"`
		tightUrn = `cap:in="media:enc=utf8;page";title;out="media:enc=utf8;title"`
	)
	registry := registryWith([]*cap.Cap{
		buildCap(looseUrn, "count", []string{"media:enc=utf8"}, "media:count;numeric"),
		buildCap(tightUrn, "title", []string{"media:enc=utf8;page"}, "media:enc=utf8;title"),
	})
	loose := func() *planner.StrandStep {
		return capStep(looseUrn, "count", "media:enc=utf8", "media:count;numeric")
	}
	tight := func() *planner.StrandStep {
		return capStep(tightUrn, "title", "media:enc=utf8;page", "media:enc=utf8;title")
	}
	fromInput := func(step *planner.StrandStep) *planner.StrandStep {
		step.Inputs = []planner.CapInput{{ArgUrn: step.FromSpec, Source: planner.NewArgSourceStrandInput()}}
		return step
	}
	// The steps as given: each names its own source, and none is chained to
	// the one before it.
	strandOf := func(steps ...*planner.StrandStep) *planner.Strand {
		return &planner.Strand{
			Steps:          steps,
			SourceMediaUrn: steps[0].FromSpec,
			TargetMediaUrn: steps[len(steps)-1].ToSpec,
			TotalSteps:     len(steps),
			CapStepCount:   len(steps),
			Description:    "fan-out",
		}
	}

	// Both steps take the strand's input; one declares it more tightly.
	for _, steps := range [][]*planner.StrandStep{
		{fromInput(loose()), fromInput(tight())},
		{fromInput(tight()), fromInput(loose())},
	} {
		resolved, err := resolveStrand(strandOf(steps...), registry, 0)
		require.Nil(t, err)
		require.Len(t, resolved.Nodes(), 3, "the input once, and what each step makes")
		require.Len(t, resolved.InputAnchorIds(), 1)
		anchor := resolved.InputAnchorIds()[0]
		assert.True(t, resolved.NodeUrn(anchor).IsEquivalent(mediaUrn("media:enc=utf8;page")),
			"the narrower type a step declares for it, whichever step comes first")
		for _, edge := range resolved.Edges() {
			assert.Equal(t, []NodeId{anchor}, edge.SourceNodes())
		}
	}

	// A producer that is no step of the strand.
	orphan := tight()
	orphan.Inputs = []planner.CapInput{{ArgUrn: orphan.FromSpec, Source: planner.NewArgSourceStep(mustStepToken(t, "no-such-step"))}}
	_, err := resolveStrand(strandOf(fromInput(loose()), orphan), registry, 4)
	require.NotNil(t, err)
	assert.Equal(t, ErrAbstractionDisconnectedStrand, err.Kind)
	require.NotNil(t, err.StrandIndex)
	assert.Equal(t, 4, *err.StrandIndex)
}

// TEST7228: two steps that take the strand's input give it two types; the node
// keeps the one inside the other, even where the two score the same specificity
// (`ext=jpeg|png|webp` and `ext=jpeg|png`), and two types neither of which is
// inside the other are a conflict.
func Test7228_a_strand_input_keeps_the_narrower_of_two_types(t *testing.T) {
	const (
		wideUrn   = `cap:in="media:ext=jpeg|png|webp;image";measure;out="media:numeric;size"`
		narrowUrn = `cap:in="media:ext=jpeg|png;image";thumbnail;out="media:ext=png;image;thumbnail"`
		otherUrn  = `cap:in="media:ext=png|webp;image";sharpen;out="media:ext=png;image;sharp"`
	)
	registry := registryWith([]*cap.Cap{
		buildCap(wideUrn, "measure", []string{"media:ext=jpeg|png|webp;image"}, "media:numeric;size"),
		buildCap(narrowUrn, "thumbnail", []string{"media:ext=jpeg|png;image"}, "media:ext=png;image;thumbnail"),
		buildCap(otherUrn, "sharpen", []string{"media:ext=png|webp;image"}, "media:ext=png;image;sharp"),
	})
	wide := func() *planner.StrandStep {
		return capStep(wideUrn, "measure", "media:ext=jpeg|png|webp;image", "media:numeric;size")
	}
	narrow := func() *planner.StrandStep {
		return capStep(narrowUrn, "thumbnail", "media:ext=jpeg|png;image", "media:ext=png;image;thumbnail")
	}
	other := func() *planner.StrandStep {
		return capStep(otherUrn, "sharpen", "media:ext=png|webp;image", "media:ext=png;image;sharp")
	}
	strandOf := func(steps ...*planner.StrandStep) *planner.Strand {
		return &planner.Strand{
			Steps:          steps,
			SourceMediaUrn: steps[0].FromSpec,
			TargetMediaUrn: steps[len(steps)-1].ToSpec,
			TotalSteps:     len(steps),
			CapStepCount:   len(steps),
			Description:    "fan-out",
		}
	}
	assert.Equal(t,
		mediaUrn("media:ext=jpeg|png|webp;image").Specificity(),
		mediaUrn("media:ext=jpeg|png;image").Specificity(),
		"the two types score the same")

	for _, steps := range [][]*planner.StrandStep{{wide(), narrow()}, {narrow(), wide()}} {
		resolved, err := resolveStrand(strandOf(steps...), registry, 0)
		require.Nil(t, err)
		anchor := resolved.InputAnchorIds()[0]
		assert.True(t, resolved.NodeUrn(anchor).IsEquivalent(mediaUrn("media:ext=jpeg|png;image")),
			"the type inside the other, whichever step comes first")
	}

	_, err := resolveStrand(strandOf(narrow(), other()), registry, 2)
	require.NotNil(t, err)
	assert.Equal(t, ErrAbstractionNodeMediaConflict, err.Kind)
	assert.Equal(t,
		"node 'strand 2 input' is given media URNs neither of which is inside the other: "+
			"'media:ext=jpeg|png;image' and 'media:ext=png|webp;image'",
		err.Message)
}

// TEST7278: a strand is written from what its source is labelled, a complete
// thing: a JSON record file, and a market quote record, a live feed's content
// planned as a sequence, take the edge into the collection of JSON objects,
// whose input refuses lists and names no market quote, and the strand through
// it and the save of a JSON list of records is written as notation; the text
// reads back with its input typed by what the steps need, writes the same text
// again, and a run binds the source to that input.
func Test7278_a_strand_is_written_from_what_its_source_is_labelled(t *testing.T) {
	const (
		collectUrn = `cap:collect-json-objects;in="media:enc=utf8;fmt=json;!list;record";out="media:enc=utf8;fmt=json;list;record"`
		saveUrn    = `cap:in="media:enc=utf8;fmt=json;list;record;!ext";out="media:enc=utf8;ext=json;fmt=json;list;record";save-as-json`
		noList     = "media:enc=utf8;fmt=json;!list;record"
	)
	collect := buildCap(collectUrn, "Collect JSON Objects into Array", []string{noList}, "media:enc=utf8;fmt=json;list;record")
	collect.Args[0].IsSequence = true
	save := buildCap(saveUrn, "Save as JSON List of Records", []string{"media:enc=utf8;fmt=json;list;record;!ext"}, "media:enc=utf8;ext=json;fmt=json;list;record")
	registry := registryWith([]*cap.Cap{collect, save})
	target := mediaUrn("media:enc=utf8;ext=json;fmt=json;list;record")
	recordFile := mediaUrn("media:enc=utf8;ext=json;fmt=json;record")
	quote := mediaUrn("media:enc=utf8;fmt=json;market-quote;record")
	sources := []struct {
		media      *urn.MediaUrn
		isSequence bool
	}{
		{recordFile, false},
		{quote, true},
	}
	graph := planner.NewLiveCapFab()
	graph.AddCap(collect)
	graph.AddCap(save)
	graph.SetBookends([]*urn.MediaUrn{recordFile, target})
	graph.SetLiveContents([]*urn.MediaUrn{quote})

	for _, planned := range sources {
		source := planned.media
		assert.False(t, source.ConformsTo(mediaUrn(noList)), "read as a type, %s may be a list", source)
		var strand *planner.Strand
		for _, found := range admitted(graph.FindPathsToExactTarget(source, target, planned.isSequence, 4, 10)) {
			if found.CapStepCount == 2 {
				strand = found
			}
		}
		require.NotNil(t, strand, "from %s, the collection then the save is a route", source)
		written, err := FromStrand(strand, registry)
		require.Nil(t, err, "the strand from %s is written as a machine", source)
		notation := written.ToMachineNotation()
		read, parseErr := ParseMachine(notation, registry)
		require.Nil(t, parseErr, "%s must read back", notation)
		assert.Equal(t, notation, read.ToMachineNotation(), "the text read back writes the same text")
		inputs := read.Strands()[0].InputAnchors()
		require.Len(t, inputs, 1, notation)
		assert.True(t, inputs[0].IsEquivalent(mediaUrn(noList)), "%s: the input is %s", notation, inputs[0])
		assert.True(t, source.Satisfies(inputs[0]), "a run binds %s to %s", source, inputs[0])
	}
}

// TEST7285: what a patch step gives a source is a complete thing when the
// source is: from a YAML record file, the route through YAML to JSON (a patch,
// keeping the record) to the save of a JSON record, whose input refuses lists,
// is written as notation, reads back and writes the same text again, where the
// converted record, read as a type, may have been a list.
func Test7285_a_patch_step_gives_a_complete_thing_from_a_planned_source(t *testing.T) {
	const (
		yamlToJsonUrn = `cap:convert-format;effect=patch;in="media:enc=utf8;fmt=yaml";out="media:enc=utf8;fmt=json;!ext";yaml-to-json`
		saveUrn       = `cap:in="media:enc=utf8;fmt=json;!list;record;!ext";out="media:enc=utf8;ext=json;fmt=json;record";save-as-json`
		recordNoFile  = "media:enc=utf8;fmt=json;!list;record;!ext"
	)
	yamlToJson := buildCap(yamlToJsonUrn, "Convert YAML to JSON", []string{"media:enc=utf8;fmt=yaml"}, "media:enc=utf8;fmt=json;!ext")
	save := buildCap(saveUrn, "Save as JSON Record", []string{recordNoFile}, "media:enc=utf8;ext=json;fmt=json;record")
	registry := registryWith([]*cap.Cap{yamlToJson, save})
	source := mediaUrn("media:enc=utf8;ext=yaml;fmt=yaml;record")
	target := mediaUrn("media:enc=utf8;ext=json;fmt=json;record")
	graph := planner.NewLiveCapFab()
	graph.AddCap(yamlToJson)
	graph.AddCap(save)
	graph.SetBookends([]*urn.MediaUrn{source, target})

	var strand *planner.Strand
	for _, found := range admitted(graph.FindPathsToExactTarget(source, target, false, 4, 10)) {
		if found.CapStepCount == 2 {
			strand = found
		}
	}
	require.NotNil(t, strand, "YAML to JSON, then the record save, is a route")
	converted := strand.Steps[0].ToSpec
	assert.False(t, converted.ConformsTo(mediaUrn(recordNoFile)), "read as a type, %s may be a list", converted)
	written, err := FromStrand(strand, registry)
	require.Nil(t, err, "the strand from %s is written as a machine", source)
	notation := written.ToMachineNotation()
	read, parseErr := ParseMachine(notation, registry)
	require.Nil(t, parseErr, "%s must read back", notation)
	assert.Equal(t, notation, read.ToMachineNotation(), "the text read back writes the same text")
	inputs := read.Strands()[0].InputAnchors()
	require.Len(t, inputs, 1, notation)
	assert.True(t, inputs[0].IsEquivalent(mediaUrn("media:enc=utf8;fmt=yaml;!list;record")), "%s: the input is %s", notation, inputs[0])
	assert.True(t, source.Satisfies(inputs[0]), "a run binds %s to %s", source, inputs[0])
}

// TEST7279: a strand's input holds what the route was planned from, a complete
// thing. A market quote record, which names no `list`, feeds the collection of
// JSON objects, whose input refuses lists; a second step that reads the input
// as a record with no list keeps the quote, which is one; and the same record
// handed to the resolver as a given input fits, while as a type it may be a
// list.
func Test7279_a_strand_input_is_what_its_source_is_labelled(t *testing.T) {
	const (
		collectUrn = `cap:collect-json-objects;in="media:enc=utf8;fmt=json;!list;record";out="media:enc=utf8;fmt=json;list;record"`
		toYamlUrn  = `cap:in="media:enc=utf8;fmt=json;!list;record";to-yaml;out="media:enc=utf8;fmt=yaml;record"`
		quote      = "media:enc=utf8;fmt=json;market-quote;record"
		noList     = "media:enc=utf8;fmt=json;!list;record"
	)
	collect := buildCap(collectUrn, "collect", []string{noList}, "media:enc=utf8;fmt=json;list;record")
	collect.Args[0].IsSequence = true
	registry := registryWith([]*cap.Cap{
		collect,
		buildCap(toYamlUrn, "to yaml", []string{noList}, "media:enc=utf8;fmt=yaml;record"),
	})
	assert.False(t, mediaUrn(quote).ConformsTo(mediaUrn(noList)), "as a type the quote may be a list")
	assert.True(t, mediaUrn(quote).Satisfies(mediaUrn(noList)), "the quote is no list")

	strandOf := func(steps ...*planner.StrandStep) *planner.Strand {
		return &planner.Strand{
			Steps:          steps,
			SourceMediaUrn: mediaUrn(quote),
			TargetMediaUrn: steps[len(steps)-1].ToSpec,
			TotalSteps:     len(steps),
			CapStepCount:   len(steps),
			Description:    "from a market quote",
		}
	}
	collecting := func() *planner.StrandStep {
		return capStep(collectUrn, "collect", quote, "media:enc=utf8;fmt=json;list;record")
	}
	toYaml := func() *planner.StrandStep {
		return capStep(toYamlUrn, "to yaml", noList, "media:enc=utf8;fmt=yaml;record")
	}
	resolved, err := resolveStrand(strandOf(collecting()), registry, 0)
	require.Nil(t, err, "the quote feeds the collection")
	assert.True(t, resolved.NodeUrn(resolved.InputAnchorIds()[0]).IsEquivalent(mediaUrn(quote)))

	for _, steps := range [][]*planner.StrandStep{{collecting(), toYaml()}, {toYaml(), collecting()}} {
		resolved, err := resolveStrand(strandOf(steps...), registry, 0)
		require.Nil(t, err, "the quote is a record with no list")
		anchor := resolved.NodeUrn(resolved.InputAnchorIds()[0])
		assert.True(t, anchor.IsEquivalent(mediaUrn(quote)),
			"the input holds the quote, whichever step comes first: %s", anchor)
	}

	wiring := func() []preInternedWiring {
		return []preInternedWiring{{
			tokenId:       planner.MintStepToken(),
			capUrn:        capUrnVal(collectUrn),
			sourceNodeIds: []NodeId{0},
			targets:       []wiringTarget{{node: 1}},
		}}
	}
	nodes := func() []*urn.MediaUrn {
		return []*urn.MediaUrn{mediaUrn(quote), mediaUrn("media:enc=utf8;fmt=json;list;record")}
	}
	_, err = resolvePreInterned(nodes(), []NodeId{0}, wiring(), registry, 0)
	require.Nil(t, err, "a given quote fits")
	_, err = resolvePreInterned(nodes(), nil, wiring(), registry, 0)
	require.NotNil(t, err)
	assert.Equal(t, ErrAbstractionUnmatchedSourceInCapArgs, err.Kind)
}

// TEST12837: the resolver holds a wiring it is handed to the names its cap's
// definition declares, whoever built the wiring: a member or a target naming
// what the cap does not declare is refused by name, with what it does declare.
func Test12837_the_resolver_refuses_names_a_definition_does_not_declare(t *testing.T) {
	const capUrnStr = `cap:in="media:document;ext=pdf";extract;out="media:enc=utf8;ext=txt;plain-text"`
	registry := registryWith([]*cap.Cap{buildCap(capUrnStr, "extract", []string{"media:document;ext=pdf"}, "media:enc=utf8;ext=txt;plain-text")})
	nodes := func() []*urn.MediaUrn {
		return []*urn.MediaUrn{mediaUrn("media:document;ext=pdf"), mediaUrn("media:enc=utf8;ext=txt;plain-text")}
	}
	wiring := func(arg string, target wiringTarget) []preInternedWiring {
		return []preInternedWiring{{
			tokenId:      planner.MintStepToken(),
			capUrn:       capUrnVal(capUrnStr),
			namedSources: []namedSource{{name: arg, source: NodeSource(0)}},
			targets:      []wiringTarget{target},
		}}
	}

	// By the names the definition declares, it resolves.
	resolved, err := resolvePreInterned(nodes(), nil, wiring("input", wiringTarget{name: "output", hasName: true, node: 1}), registry, 0)
	require.Nil(t, err)
	assert.Equal(t, NodeId(1), mainTarget(t, resolved.Edges()[0]))

	_, err = resolvePreInterned(nodes(), nil, wiring("document", wiringTarget{node: 1}), registry, 2)
	require.NotNil(t, err)
	assert.Equal(t, ErrAbstractionUnknownArgName, err.Kind)
	assert.Contains(t, err.Message, "strand 2: ")
	assert.Contains(t, err.Message, "declares no arg named 'document' (it declares: input)")

	_, err = resolvePreInterned(nodes(), nil, wiring("input", wiringTarget{name: "text", hasName: true, node: 1}), registry, 2)
	require.NotNil(t, err)
	assert.Equal(t, ErrAbstractionUnknownOutputName, err.Kind)
	assert.Contains(t, err.Message, "declares no output named 'text' (it declares: output)")
}

// ===================================================================
// Helpers
// ===================================================================

func pdfExtractEmbedRegistry() *fabric.FabricRegistry {
	extract := buildCap(
		`cap:in="media:document;ext=pdf";extract;out="media:txt;enc=utf8"`,
		"extract",
		[]string{"media:document;ext=pdf"},
		`media:txt;enc=utf8`,
	)
	embed := buildCap(
		`cap:in="media:enc=utf8";embed;out="media:vec;record"`,
		"embed",
		[]string{"media:enc=utf8"},
		`media:vec;record`,
	)
	return registryWith([]*cap.Cap{extract, embed})
}

func containsStr(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(substr) == 0 || findSubstr(s, substr))
}

func findSubstr(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

// mustStepToken parses a fixture's literal token through the one door tokens
// come in by. A fixture that names an empty token is a broken fixture.
func mustStepToken(t *testing.T, raw string) planner.StepToken {
	t.Helper()
	token, err := planner.ParseStepToken(raw)
	require.NoError(t, err)
	return token
}

// mainTarget is the node an edge's main output goes to; the edges these
// fixtures build all take it.
func mainTarget(t *testing.T, edge *MachineEdge) NodeId {
	t.Helper()
	node, taken := edge.MainTarget()
	require.True(t, taken, "the edge takes its cap's main output: %s", edge)
	return node
}

// TEST12848: a strand that takes another output of a cap knits into a machine
// whose step takes that output by its name; the notation says so and reads
// back as the same machine. A strand that takes an output its cap does not
// declare as another output — an unknown URN, or the main one — is refused,
// naming the outputs it could take.
func Test12848_a_strand_through_another_output_knits_into_a_machine(t *testing.T) {
	split := buildCap(`cap:in="media:enc=utf8;ext=txt;plain-text";split;out="media:enc=utf8;head"`, "split", []string{"media:enc=utf8;ext=txt;plain-text"}, "media:enc=utf8;head")
	split.Outputs[0].Name = "head"
	split.AddOutput(*cap.NewCapOutput("media:enc=utf8;rest", "rest", "the rest"))
	parts := cap.NewCapOutput("media:enc=utf8;part", "parts", "the parts")
	parts.IsSequence = true
	split.AddOutput(*parts)
	split.AddOutput(*cap.NewCapOutput("media:enc=utf8;same", "same", "the input").CarryingInput())
	count := buildCap(`cap:in="media:enc=utf8;rest";count;out="media:integer;numeric"`, "count", []string{"media:enc=utf8;rest"}, "media:integer;numeric")
	registry := registryWith([]*cap.Cap{split, count})

	first := capStep(split.Urn.String(), "split", "media:enc=utf8;ext=txt;plain-text", "media:enc=utf8;rest")
	first.OutputUrn = mediaUrn("media:enc=utf8;rest")
	second := capStep(count.Urn.String(), "count", "media:enc=utf8;rest", "media:integer;numeric")
	m, err := FromStrand(strandFromSteps([]*planner.StrandStep{first, second}, "split then count"), registry)
	require.Nil(t, err, "a strand through another output knits: %v", err)
	var splitEdge *MachineEdge
	for _, edge := range m.Strands()[0].Edges() {
		if edge.CapUrn.IsEquivalent(split.Urn) {
			splitEdge = edge
		}
	}
	require.NotNil(t, splitEdge, "split's step")
	require.Len(t, splitEdge.Outputs, 1)
	assert.Equal(t, "rest", splitEdge.Outputs[0].OutputName)
	notation := m.ToMachineNotation()
	assert.Contains(t, notation, "rest=")
	reread, parseErr := ParseMachine(notation, registry)
	require.Nil(t, parseErr, "the notation reads back: %v", parseErr)
	assert.True(t, reread.IsEquivalent(m), notation)

	for _, wrong := range []string{"media:enc=utf8;nowhere", "media:enc=utf8;head"} {
		step := capStep(split.Urn.String(), "split", "media:enc=utf8;ext=txt;plain-text", wrong)
		step.OutputUrn = mediaUrn(wrong)
		_, err := FromStrand(strandFromSteps([]*planner.StrandStep{step}, "wrong"), registry)
		require.NotNil(t, err, wrong)
		assert.Equal(t, ErrAbstractionUnknownStrandOutput, err.Kind, err.Error())
		assert.Contains(t, err.Error(), "declares no other output '"+wrong+"'")
		assert.Contains(t, err.Error(), "it declares: media:enc=utf8;rest, media:enc=utf8;part, media:enc=utf8;same")
	}
}

// yamlToJson is YAML to JSON as the fabric publishes it: a patch that keeps
// the shape it is given and gives content, not a file.
const yamlToJson = `cap:convert-format;effect=patch;in="media:enc=utf8;fmt=yaml";yaml-to-json;out="media:enc=utf8;fmt=json;!ext"`

// TEST7246: a machine read back from its text types an input of the machine by
// what the steps after it need, carried back through a patch: JSON to YAML,
// then a save that takes a YAML list of records, types the input a JSON list of
// records and the node between them a YAML list of records, content and no
// file, whether its members are named or not.
func Test7246_an_input_is_typed_by_what_the_steps_after_a_patch_need(t *testing.T) {
	save := `cap:in="media:enc=utf8;fmt=yaml;list;record;!ext";out="media:enc=utf8;ext=yaml;fmt=yaml;list;record";save-as-yaml`
	registry := registryWith([]*cap.Cap{
		buildCap(jsonToYaml, "json to yaml", []string{"media:enc=utf8;fmt=json"}, "media:enc=utf8;!ext;fmt=yaml"),
		buildCap(save, "save", []string{"media:enc=utf8;fmt=yaml;list;record;!ext"}, "media:enc=utf8;ext=yaml;fmt=yaml;list;record"),
	})
	headers := "[to_yaml " + jsonToYaml + "][save " + save + "]"
	for _, wirings := range []string{
		"[(input=n0) -> to_yaml -> (output=n1)][(input=n1) -> save -> (output=n2)]",
		"[n1 -> save -> n2][n0 -> to_yaml -> n1]",
	} {
		machine, names, err := ParseMachineWithNodeNames(headers+wirings, registry)
		require.Nil(t, err, "%s must read back", wirings)
		strand := machine.Strands()[0]
		n0 := strand.NodeUrn(names[0]["n0"])
		n1 := strand.NodeUrn(names[0]["n1"])
		assert.True(t, n0.IsEquivalent(mediaUrn("media:enc=utf8;fmt=json;list;record")), "%s: n0 is %s", wirings, n0)
		assert.True(t, n1.IsEquivalent(mediaUrn("media:enc=utf8;!ext;fmt=yaml;list;record")), "%s: n1 is %s", wirings, n1)
	}
}

// TEST7247: what an input of the machine must be is carried back from every
// step its patch's output is bound into, a gather included: YAML converted to
// JSON and gathered with JSON records that are not lists types the YAML input a
// YAML record that is not a list, and what the patch gives a JSON record that
// is not a list, content and no file.
func Test7247_an_input_is_typed_through_a_patch_by_the_gather_after_it(t *testing.T) {
	collect := `cap:in="media:enc=utf8;fmt=json;!list;record";collect-json-objects;out="media:enc=utf8;fmt=json;list;record"`
	collectCap := buildCap(collect, "collect", []string{"media:enc=utf8;fmt=json;!list;record"}, "media:enc=utf8;fmt=json;list;record")
	collectCap.Args[0].IsSequence = true
	registry := registryWith([]*cap.Cap{
		buildCap(yamlToJson, "yaml to json", []string{"media:enc=utf8;fmt=yaml"}, "media:enc=utf8;fmt=json;!ext"),
		collectCap,
	})
	headers := "[yaml_to_json " + yamlToJson + "][collect " + collect + "]"
	for _, wirings := range []string{
		"[from_yaml -> yaml_to_json -> converted][(converted, already_json) -> collect -> collected]",
		"[(converted, already_json) -> collect -> collected][from_yaml -> yaml_to_json -> converted]",
	} {
		machine, names, err := ParseMachineWithNodeNames(headers+wirings, registry)
		require.Nil(t, err, "%s must read back", wirings)
		strand := machine.Strands()[0]
		fromYaml := strand.NodeUrn(names[0]["from_yaml"])
		converted := strand.NodeUrn(names[0]["converted"])
		assert.True(t, fromYaml.IsEquivalent(mediaUrn("media:enc=utf8;fmt=yaml;!list;record")), "%s: from_yaml is %s", wirings, fromYaml)
		assert.True(t, converted.IsEquivalent(mediaUrn("media:enc=utf8;!ext;fmt=json;!list;record")), "%s: converted is %s", wirings, converted)
	}
}
