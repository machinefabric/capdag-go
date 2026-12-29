package machine

import (
	"fmt"
	"math/big"
	"sort"

	lungo "github.com/machinefabric/lungo-go"

	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/fabric"
	capformal "github.com/machinefabric/capdag-go/formal"
	"github.com/machinefabric/capdag-go/urn"
	taggedformal "github.com/machinefabric/tagged-urn-go/formal"
)

// Ways puts the machines a planner found in the order they are offered.
//
// The planner finds many machines that make what is asked. Whoever offers them
// to a person puts them in the one order the proved model decides
// (formal/CapDAG/Offer: arrange): the plain ways first, the first of them the
// one recommended; the less direct ones after them; and apart, those that
// cannot run on this machine. This reads what the model asks of each machine
// from its steps and their definitions, and decides nothing itself. Machines
// are added in the planner's order (Add), then arranged (Arrange).
//
// Mirrors Rust's planner::ways. It stands beside Machine, which this module's
// planner package cannot import.
type Ways struct {
	registry *fabric.FabricRegistry
	// many: the ways are given several inputs.
	many bool
	// abstracts are the fabric's abstract capabilities, the narrowest first: a
	// capability is a case of the nearest one above it.
	abstracts []*cap.Cap
	// caps are the capabilities of the ways, each once: the model knows a step
	// by its capability's place here.
	caps []*cap.Cap
	ways []wayFacts
}

// wayFacts is what the model asks of one way.
type wayFacts struct {
	strands []capformal.Strand
	// steps are its steps' capabilities, by their places.
	steps []int
	// reads is what it reads the inputs as, their file type left out.
	reads []*urn.MediaUrn
}

// WayResult is what stands at a result of a way.
type WayResult struct {
	// Each says it is one for each input, not one made of all of them.
	Each bool
	// Parts is how many sequences steps gave, one inside another, it holds.
	Parts int
	// Joined says a join of parts led to it.
	Joined bool
}

// ArrangedWays is where each way is put, by its place among those added.
type ArrangedWays struct {
	// First are the ways listed at once, the recommended one first.
	First []int
	// More are the less direct ones.
	More []int
	// LeftOut are those not to be run on this machine.
	LeftOut []int
	// Taken is the only way there is, when it makes something of what it is
	// given: it may be taken without asking. Nil when there is none.
	Taken *int
	// Worded are the steps each way added is said by, as places in Ways.Cap:
	// all of them, but for a last step every way listed first shares.
	Worded [][]int
}

// Offered are the ways offered, in the order they are offered.
func (a ArrangedWays) Offered() []int {
	return append(append(make([]int, 0, len(a.First)+len(a.More)), a.First...), a.More...)
}

// NewWays is no ways yet. many: they are given several inputs.
func NewWays(registry *fabric.FabricRegistry, many bool) *Ways {
	var abstracts []*cap.Cap
	for _, known := range registry.GetCachedCaps() {
		if known.IsAbstract {
			abstracts = append(abstracts, known)
		}
	}
	sort.SliceStable(abstracts, func(i, j int) bool {
		a, b := abstracts[i].Urn, abstracts[j].Urn
		if a.Specificity() != b.Specificity() {
			return a.Specificity() > b.Specificity()
		}
		return a.Less(b)
	})
	return &Ways{registry: registry, many: many, abstracts: abstracts}
}

// Add adds a way by its machine's notation, after those the planner gave before
// it, and answers its place: how many were added before it.
//
// The notation, and not the machine at hand: a machine made of a route holds at
// its input the source the route was planned from, the same for every way,
// while one read from its text holds what its steps read it as, which is what
// tells a close reading from a loose one.
func (w *Ways) Add(notation string) (int, error) {
	m, parseErr := FromString(notation, w.registry)
	if parseErr != nil {
		return 0, fmt.Errorf("a way could not be read back from its notation: %w", parseErr)
	}
	facts := wayFacts{}
	for _, strand := range m.Strands() {
		formal := capformal.Strand{Steps: []capformal.Step{}, Ends: []*big.Int{}}
		for _, edge := range strand.Edges() {
			definition, err := w.registry.GetCap(edge.CapUrn.String())
			if err != nil {
				return 0, fmt.Errorf("the definition of a way's step could not be had: %w", err)
			}
			number := w.number(definition)
			kind := number
			for _, above := range w.abstracts {
				if definition.Urn.ConformsTo(above.Urn) {
					kind = w.number(above)
					break
				}
			}
			step, err := wayStep(strand, edge, definition, number, kind)
			if err != nil {
				return 0, err
			}
			facts.steps = append(facts.steps, number)
			formal.Steps = append(formal.Steps, step)
		}
		for _, id := range strand.OutputAnchorIds() {
			formal.Ends = append(formal.Ends, big.NewInt(int64(id)))
		}
		facts.strands = append(facts.strands, formal)
		// That a value is a file of some type is left out: a step that takes
		// prose reads a .txt as closely as one that takes the file.
		for _, media := range strand.InputAnchors() {
			facts.reads = append(facts.reads, media.WithoutTag("ext"))
		}
	}
	w.ways = append(w.ways, facts)
	return len(w.ways) - 1, nil
}

// Cap is the capability at a place of the table the ways name their steps by.
func (w *Ways) Cap(place int) *cap.Cap { return w.caps[place] }

// Steps are the steps of the way at place, in order, as places in Cap.
func (w *Ways) Steps(place int) []int { return append([]int(nil), w.ways[place].steps...) }

// Results is what the way at place gives: what stands at each of its results.
func (w *Ways) Results(place int) []WayResult {
	stands := waysDecided(capformal.Results(w.many, w.ways[place].strands))
	results := make([]WayResult, len(stands))
	for i, s := range stands {
		results[i] = WayResult{Each: s.Each, Parts: int(s.Parts.Int64()), Joined: s.Joined}
	}
	return results
}

// PassingStep is the first step of the way at place that passes on what it is
// given, all of it or some, and makes nothing of it; nil when none does.
func (w *Ways) PassingStep(place int) *cap.Cap {
	for _, at := range w.ways[place].steps {
		if passesOn(w.caps[at]) {
			return w.caps[at]
		}
	}
	return nil
}

// Arrange puts the ways in order. hosted says of each, in the order they were
// added, whether every cartridge it needs is on this machine or has a build for
// it. It panics when hosted does not say it of each way added.
func (w *Ways) Arrange(hosted []bool) ArrangedWays {
	if len(hosted) != len(w.ways) {
		panic(fmt.Sprintf("capdag: whether it can run here is said of %d ways, and %d were added", len(hosted), len(w.ways)))
	}
	// Ways that read the same are told apart once.
	var readings [][]*urn.MediaUrn
	readingOf := make([]int, len(w.ways))
	here := map[int]bool{}
	for i, way := range w.ways {
		at := -1
		for k, known := range readings {
			if sameReading(known, way.reads) {
				at = k
				break
			}
		}
		if at < 0 {
			at = len(readings)
			readings = append(readings, way.reads)
		}
		readingOf[i] = at
		here[at] = here[at] || hosted[i]
	}
	closest := make([]bool, len(readings))
	for i, reading := range readings {
		closest[i] = true
		for other, hosts := range here {
			if hosts && waysDecided(capformal.ReadsCloser(formalMedia(readings[other]), formalMedia(reading))) {
				closest[i] = false
			}
		}
	}
	ways := make([]capformal.Way, len(w.ways))
	for i, way := range w.ways {
		ways[i] = waysDecided(capformal.Describe(w.many, hosted[i], closest[readingOf[i]], way.strands))
	}
	placed := waysDecided(capformal.Arrange(!w.many, ways))
	arranged := ArrangedWays{First: placesOf(placed.First), More: placesOf(placed.More), LeftOut: placesOf(placed.LeftOut)}
	if placed.Taken.Valid {
		taken := int(placed.Taken.Value.Int64())
		arranged.Taken = &taken
	}
	listed := make([]capformal.Way, len(arranged.First))
	for i, k := range arranged.First {
		listed[i] = ways[k]
	}
	shared := waysDecided(capformal.SharedEnd(listed))
	for _, way := range ways {
		arranged.Worded = append(arranged.Worded, placesOf(waysDecided(capformal.Worded(shared, way.Steps))))
	}
	return arranged
}

func (w *Ways) number(definition *cap.Cap) int {
	for place, known := range w.caps {
		if known.Urn.IsEquivalent(definition.Urn) {
			return place
		}
	}
	w.caps = append(w.caps, definition)
	return len(w.caps) - 1
}

// passesOn says whether a step's output is its input as it is: it makes nothing
// of it.
func passesOn(definition *cap.Cap) bool { return definition.Urn.Effect() == urn.CapEffectNone }

// wayStep is a step, as the model asks of it.
func wayStep(strand *MachineStrand, edge *MachineEdge, definition *cap.Cap, number, kind int) (capformal.Step, error) {
	same := func(of *urn.MediaUrn, declared string) (bool, error) {
		media, err := urn.NewMediaUrnFromString(declared)
		if err != nil {
			return false, fmt.Errorf("the definition of '%s' names a media type that cannot be read: %w", definition.Urn, err)
		}
		return of.IsEquivalent(media), nil
	}
	step := capformal.Step{
		Cap: big.NewInt(int64(number)), Kind: big.NewInt(int64(kind)), Passes: passesOn(definition),
		Takes: []capformal.Taken{}, Gives: []capformal.Given{},
	}
	var from []NodeId
	for _, binding := range edge.Assignment {
		if binding.Source.IsConstant {
			continue
		}
		taken := capformal.Taken{Node: big.NewInt(int64(binding.Source.Node))}
		for _, arg := range definition.GetArgs() {
			if !arg.IsSequence {
				continue
			}
			is, err := same(binding.CapArgMediaUrn, arg.MediaUrn)
			if err != nil {
				return step, err
			}
			taken.Several = taken.Several || is
		}
		for _, output := range edge.Outputs {
			taken.Inside = taken.Inside || output.OutputMediaUrn.ConformsTo(binding.CapArgMediaUrn)
		}
		from = append(from, binding.Source.Node)
		step.Takes = append(step.Takes, taken)
	}
	for _, output := range edge.Outputs {
		given := capformal.Given{Node: big.NewInt(int64(output.Node))}
		for _, declared := range definition.GetOutputs() {
			if !declared.IsSequence {
				continue
			}
			is, err := same(output.OutputMediaUrn, declared.MediaUrn)
			if err != nil {
				return step, err
			}
			given.Several = given.Several || is
		}
		step.Gives = append(step.Gives, given)
	}
	step.SameType = len(from) == 1 && len(edge.Outputs) == 1 &&
		strand.NodeUrn(from[0]).IsEquivalent(strand.NodeUrn(edge.Outputs[0].Node))
	return step, nil
}

func sameReading(a, b []*urn.MediaUrn) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].Equals(b[i]) {
			return false
		}
	}
	return true
}

func formalMedia(media []*urn.MediaUrn) []taggedformal.Wf {
	formal := make([]taggedformal.Wf, len(media))
	for i, m := range media {
		formal[i] = m.Formal()
	}
	return formal
}

func placesOf(numbers []*big.Int) []int {
	places := make([]int, len(numbers))
	for i, n := range numbers {
		places[i] = int(n.Int64())
	}
	return places
}

// waysDecided is the model's answer. The model is total: an error is a value it
// could not be handed, a defect of this package.
func waysDecided[T any](answer T, err error) T {
	if err != nil {
		panic(fmt.Sprintf("capdag: the model could not decide: %v", err))
	}
	return answer
}
