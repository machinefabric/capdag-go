package planner

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/fabric"
	"github.com/machinefabric/capdag-go/media"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
	taggedurn "github.com/machinefabric/tagged-urn-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// admitted is what a search gave, failing the test when the search refused
// its source.
func admitted[T any](value T, err *PlannerError) T {
	if err != nil {
		panic(err.Error())
	}
	return value
}

// makeTestCapForGraph creates a minimal cap for live_cap_fab tests.
func makeTestCapForGraph(inSpec, outSpec, op, title string) *cap.Cap {
	capUrn := urn.NewCapUrn(inSpec, outSpec, map[string]taggedurn.Constraint{"op": taggedurn.Exact(op)})
	stdin := inSpec
	mainArg := cap.NewCapArg(inSpec, "input", true, []cap.ArgSource{{Stdin: &stdin}})
	return cap.NewCapWithArgs(capUrn, title, []string{"test"}, []cap.CapArg{mainArg})
}

// allBookends is a bookend set that treats every URN appearing in the given
// caps (in or out direction) as a bookend. Tests use it when they want graph
// reachability without an extra "filter to file formats" constraint — the
// planner's bookend filter is exercised elsewhere (TEST7229).
func allBookends(t *testing.T, caps ...*cap.Cap) []*urn.MediaUrn {
	var bookends []*urn.MediaUrn
	for _, c := range caps {
		specs := []string{c.Urn.InSpec(), c.Urn.OutSpec()}
		// Every output the cap gives, not only its main one.
		for _, output := range c.Outputs {
			specs = append(specs, output.MediaUrn)
		}
		for _, spec := range specs {
			u, err := urn.NewMediaUrnFromString(spec)
			require.NoError(t, err)
			bookends = append(bookends, u)
		}
	}
	return bookends
}

// TEST772: Tests find_paths_to_exact_target() finds multi-step paths Verifies that paths through intermediate nodes are found correctly
func Test772_find_paths_finds_multi_step_paths(t *testing.T) {
	graph := NewLiveCapFab()

	cap1 := makeTestCapForGraph("media:a", "media:b", "step1", "A to B")
	cap2 := makeTestCapForGraph("media:b", "media:c", "step2", "B to C")

	graph.AddCap(cap1)
	graph.AddCap(cap2)

	source, err := urn.NewMediaUrnFromString("media:a")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:c")
	require.NoError(t, err)

	graph.SetBookends([]*urn.MediaUrn{source, target})
	paths := admitted(graph.FindPathsToExactTarget(source, target, false, 5, 10))

	assert.Equal(t, 1, len(paths), "Should find exactly one path through intermediate node")
	assert.Equal(t, 2, len(paths[0].Steps), "Path should have 2 steps (A->B, B->C)")
	assert.Equal(t, "A to B", paths[0].Steps[0].Title())
	assert.Equal(t, "B to C", paths[0].Steps[1].Title())
}

// TEST773: Tests find_paths_to_exact_target() returns empty when no path exists Verifies that pathfinding returns no paths when target is unreachable
func Test773_find_paths_returns_empty_when_no_path(t *testing.T) {
	graph := NewLiveCapFab()

	cap1 := makeTestCapForGraph("media:a", "media:b", "step1", "A to B")
	graph.AddCap(cap1)

	source, err := urn.NewMediaUrnFromString("media:a")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:c")
	require.NoError(t, err)

	graph.SetBookends([]*urn.MediaUrn{source})
	paths := admitted(graph.FindPathsToExactTarget(source, target, false, 5, 10))

	assert.Empty(t, paths, "Should find no paths when target is unreachable")
}

// TEST774: Tests get_reachable_targets() returns all reachable targets Verifies that reachable targets include direct cap targets and cardinality variants (list versions via Collect)
func Test774_get_reachable_targets_finds_all_targets(t *testing.T) {
	graph := NewLiveCapFab()

	cap1 := makeTestCapForGraph("media:a", "media:b", "step1", "A to B")
	cap2 := makeTestCapForGraph("media:a", "media:d", "step3", "A to D")

	graph.AddCap(cap1)
	graph.AddCap(cap2)
	graph.SetBookends(allBookends(t, cap1, cap2))

	source, err := urn.NewMediaUrnFromString("media:a")
	require.NoError(t, err)

	targets := admitted(graph.GetReachableTargets(source, false, 5))

	mediaB, err := urn.NewMediaUrnFromString("media:b")
	require.NoError(t, err)
	mediaD, err := urn.NewMediaUrnFromString("media:d")
	require.NoError(t, err)

	reaches := func(needle *urn.MediaUrn) bool {
		for _, t := range targets {
			if t.MediaDef.IsEquivalent(needle) {
				return true
			}
		}
		return false
	}

	assert.True(t, reaches(mediaB), "B should be reachable")
	assert.True(t, reaches(mediaD), "D should be reachable")
}

// TEST7439: a route ends on a live output's content when what it gives is
// wholly inside that content and arrives as a sequence: a CSV file's JSON
// records, a sequence, reach the live output taking JSON records, marked as
// feeding it, with no file type; JSON that may be anything (not wholly
// records) does not; one record, not a sequence, does not.
func Test7439_a_route_ends_on_a_live_outputs_content_as_a_sequence(t *testing.T) {
	const csvUrn = "media:enc=utf8;ext=csv;fmt=csv;list;record"
	const recordUrn = "media:enc=utf8;fmt=json;record"
	const anyJSON = "media:enc=utf8;fmt=json"
	const one = "media:enc=utf8;fmt=json;one-record;record"
	parse := func(s string) *urn.MediaUrn {
		u, err := urn.NewMediaUrnFromString(s)
		require.NoError(t, err)
		return u
	}
	sequenceOf := func(c *cap.Cap) *cap.Cap {
		output := cap.NewCapOutput(c.Urn.OutSpec(), "output", "o")
		output.IsSequence = true
		c.Outputs = []cap.CapOutput{*output}
		return c
	}
	graph := NewLiveCapFab()
	graph.AddCap(sequenceOf(makeTestCapForGraph(csvUrn, recordUrn, "rows", "Rows")))
	graph.AddCap(sequenceOf(makeTestCapForGraph(csvUrn, anyJSON, "jsonify", "Jsonify")))
	graph.AddCap(makeTestCapForGraph(csvUrn, one, "first-row", "First row"))
	csv := parse(csvUrn)
	graph.SetBookends([]*urn.MediaUrn{csv})
	socket := parse("media:live;socket")
	require.NoError(t, graph.SetLiveOutputs([]*urn.MediaUrn{socket}, []*urn.MediaUrn{parse(recordUrn)}))

	targets := admitted(graph.GetReachableTargets(csv, false, 4))
	require.Len(t, targets, 1, "only the records, a sequence, end on the output")
	assert.True(t, targets[0].MediaDef.IsEquivalent(parse(recordUrn)))
	require.NotNil(t, targets[0].Output)
	assert.True(t, targets[0].Output.IsEquivalent(socket), "marked as feeding the output")
	assert.Empty(t, targets[0].Bookends, "with no file type")
	assert.True(t, graph.arrives(parse(recordUrn), true, parse(recordUrn)))
	assert.False(t, graph.arrives(parse(recordUrn), false, parse(recordUrn)), "one value does not end on a live output")
	assert.False(t, graph.arrives(parse(anyJSON), true, parse(anyJSON)))
	// A target naming the output is its content, reached only by a route
	// ending on it.
	assert.True(t, graph.arrives(parse(recordUrn), true, socket))
	assert.False(t, graph.arrives(parse(recordUrn), false, socket))
	assert.False(t, graph.arrives(csv, true, socket), "a file type is no route to the output")
}

const transcriptUrn = "media:enc=utf8;fmt=json;record;transcript"

// transcriptGraph is a graph where a WAV file becomes a transcript, a named
// record no file type is, given as a sequence of one per window when windows; a
// JSON record and any JSON are saved as .json files.
func transcriptGraph(t *testing.T, windows bool) *LiveCapFab {
	const recordFile = "media:enc=utf8;ext=json;fmt=json;record"
	transcribe := makeTestCapForGraph("media:audio;ext=wav", transcriptUrn, "transcribe", "Transcribe")
	output := cap.NewCapOutput(transcribe.Urn.OutSpec(), "output", "o")
	output.IsSequence = windows
	transcribe.Outputs = []cap.CapOutput{*output}
	graph := NewLiveCapFab()
	graph.AddCap(makeTestCapForGraph("media:audio;ext=mp3", "media:audio;ext=wav", "decode", "Decode"))
	graph.AddCap(transcribe)
	graph.AddCap(makeTestCapForGraph("media:enc=utf8;fmt=json;!ext", "media:enc=utf8;ext=json;fmt=json;?list;?record", "save-any", "Save as JSON"))
	graph.AddCap(makeTestCapForGraph("media:enc=utf8;fmt=json;!list;record;!ext", recordFile, "save-record", "Save as JSON Record"))
	graph.AddCap(makeTestCapForGraph("media:enc=utf8;fmt=json;record", "media:enc=utf8;fmt=json;note;record", "annotate", "Annotate"))
	var files []*urn.MediaUrn
	for _, file := range []string{
		"media:audio;ext=mp3",
		"media:audio;ext=wav",
		"media:enc=utf8;ext=json;fmt=json",
		"media:enc=utf8;ext=json;fmt=json;list",
		recordFile,
		"media:enc=utf8;ext=json;fmt=json;list;record",
	} {
		media, err := urn.NewMediaUrnFromString(file)
		require.NoError(t, err)
		files = append(files, media)
	}
	graph.SetBookends(files)
	return graph
}

// TEST7495: A target no file type is inside, a transcript, is reached by the route that saves one: from a WAV and an MP3 file, the transcription, then the save of a JSON record first and of any JSON after, one value or each of a sequence; a cap between the transcript and its save gives another value, and is no route to the transcript
func Test7495_a_named_record_is_reached_by_saving_it(t *testing.T) {
	transcript, err := urn.NewMediaUrnFromString(transcriptUrn)
	require.NoError(t, err)
	for _, windows := range []bool{false, true} {
		graph := transcriptGraph(t, windows)
		for file, before := range map[string][]string{"media:audio;ext=wav": nil, "media:audio;ext=mp3": {"Decode"}} {
			source, err := urn.NewMediaUrnFromString(file)
			require.NoError(t, err)
			routes := admitted(graph.FindPathsToExactTarget(source, transcript, false, 6, 50))
			require.Len(t, routes, 2, "from %s, windows %v", file, windows)
			for i, save := range []string{"Save as JSON Record", "Save as JSON"} {
				var caps []string
				forEach := false
				for _, step := range routes[i].Steps {
					if step.IsCap() {
						caps = append(caps, step.Title())
					} else {
						forEach = true
					}
				}
				assert.Equal(t, append(append([]string{}, before...), "Transcribe", save), caps)
				assert.Equal(t, windows, forEach, "each window is saved as its own file")
				assert.True(t, graph.IsBookend(routes[i].TargetMediaUrn), "the route gives a file")
				assert.True(t, routeAnswer(routes[i], transcript).IsEquivalent(transcript))
			}
		}
	}
}

// TEST7496: A target some file type is inside gains nothing from what a route saves: a record is reached by the record save and not by the generic one, whose file may be a list; and what a source can become lists files, never the transcript
func Test7496_a_target_a_file_type_is_inside_is_reached_as_before(t *testing.T) {
	graph := transcriptGraph(t, false)
	wav, err := urn.NewMediaUrnFromString("media:audio;ext=wav")
	require.NoError(t, err)
	for _, text := range []string{"media:record", "media:enc=utf8;fmt=json;record"} {
		target, err := urn.NewMediaUrnFromString(text)
		require.NoError(t, err)
		routes := admitted(graph.FindPathsToExactTarget(wav, target, false, 6, 50))
		assert.NotEmpty(t, routes)
		for _, route := range routes {
			assert.True(t, route.TargetMediaUrn.Satisfies(target), "%s gives %s", route.Description, route.TargetMediaUrn)
		}
	}
	targets := admitted(graph.GetReachableTargets(wav, false, 6))
	assert.NotEmpty(t, targets)
	for _, target := range targets {
		assert.NotEmpty(t, target.Bookends, "only files are listed")
	}
}

// TEST777: Tests type checking prevents using PDF-specific cap with PNG input Verifies that media type compatibility is enforced during pathfinding
func Test777_type_mismatch_pdf_cap_does_not_match_png_input(t *testing.T) {
	graph := NewLiveCapFab()
	pdfToText := makeTestCapForGraph("media:document;ext=pdf", "media:enc=utf8", "pdf2text", "PDF to Text")
	graph.AddCap(pdfToText)

	source, err := urn.NewMediaUrnFromString("media:ext=png;image")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:enc=utf8")
	require.NoError(t, err)

	graph.SetBookends([]*urn.MediaUrn{source})
	paths := admitted(graph.FindPathsToExactTarget(source, target, false, 5, 10))
	assert.Empty(t, paths, "Should NOT find path from PNG to text via PDF cap")
}

// TEST778: Tests type checking prevents using PNG-specific cap with PDF input Verifies that media type compatibility is enforced during pathfinding
func Test778_type_mismatch_png_cap_does_not_match_pdf_input(t *testing.T) {
	graph := NewLiveCapFab()
	pngToThumb := makeTestCapForGraph("media:ext=png;image", "media:thumbnail", "png2thumb", "PNG to Thumbnail")
	graph.AddCap(pngToThumb)

	source, err := urn.NewMediaUrnFromString("media:document;ext=pdf")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:thumbnail")
	require.NoError(t, err)

	graph.SetBookends([]*urn.MediaUrn{source})
	paths := admitted(graph.FindPathsToExactTarget(source, target, false, 5, 10))
	assert.Empty(t, paths, "Should NOT find path from PDF to thumbnail via PNG cap")
}

// TEST779: Tests get_reachable_targets() only returns targets reachable via type-compatible caps Verifies that PNG and PDF inputs reach different cap targets (not each other's)
func Test779_get_reachable_targets_respects_type_matching(t *testing.T) {
	graph := NewLiveCapFab()
	pdfToText := makeTestCapForGraph("media:document;ext=pdf", "media:enc=utf8", "pdf2text", "PDF to Text")
	pngToThumb := makeTestCapForGraph("media:ext=png;image", "media:thumbnail", "png2thumb", "PNG to Thumbnail")
	graph.AddCap(pdfToText)
	graph.AddCap(pngToThumb)
	graph.SetBookends(allBookends(t, pdfToText, pngToThumb))

	mediaTextable, err := urn.NewMediaUrnFromString("media:enc=utf8")
	require.NoError(t, err)
	mediaThumbnail, err := urn.NewMediaUrnFromString("media:thumbnail")
	require.NoError(t, err)

	reaches := func(targets []ReachableTargetInfo, needle *urn.MediaUrn) bool {
		for _, t := range targets {
			if t.MediaDef.IsEquivalent(needle) {
				return true
			}
		}
		return false
	}

	// PNG should reach thumbnail but NOT textable
	pngSource, err := urn.NewMediaUrnFromString("media:ext=png;image")
	require.NoError(t, err)
	pngTargets := admitted(graph.GetReachableTargets(pngSource, false, 5))
	assert.True(t, reaches(pngTargets, mediaThumbnail), "PNG should reach thumbnail")
	assert.False(t, reaches(pngTargets, mediaTextable), "PNG should NOT reach textable")

	// PDF should reach textable but NOT thumbnail
	pdfSource, err := urn.NewMediaUrnFromString("media:document;ext=pdf")
	require.NoError(t, err)
	pdfTargets := admitted(graph.GetReachableTargets(pdfSource, false, 5))
	assert.True(t, reaches(pdfTargets, mediaTextable), "PDF should reach textable")
	assert.False(t, reaches(pdfTargets, mediaThumbnail), "PDF should NOT reach thumbnail")
}

// TEST781: Tests find_paths_to_exact_target() enforces type compatibility across multi-step chains Verifies that paths are only found when all intermediate types are compatible
func Test781_find_paths_respects_type_chain(t *testing.T) {
	graph := NewLiveCapFab()
	resizePng := makeTestCapForGraph("media:ext=png;image", "media:resized-png", "resize", "Resize PNG")
	toThumb := makeTestCapForGraph("media:resized-png", "media:thumbnail", "thumb", "To Thumbnail")
	graph.AddCap(resizePng)
	graph.AddCap(toThumb)

	pngSource, err := urn.NewMediaUrnFromString("media:ext=png;image")
	require.NoError(t, err)
	thumbTarget, err := urn.NewMediaUrnFromString("media:thumbnail")
	require.NoError(t, err)
	pdfSource, err := urn.NewMediaUrnFromString("media:document;ext=pdf")
	require.NoError(t, err)

	// PNG should find path through resized-png to thumbnail
	graph.SetBookends([]*urn.MediaUrn{pngSource, pdfSource, thumbTarget})
	pngPaths := admitted(graph.FindPathsToExactTarget(pngSource, thumbTarget, false, 5, 10))
	assert.Equal(t, 1, len(pngPaths), "Should find 1 path from PNG to thumbnail")
	if len(pngPaths) == 1 {
		assert.Equal(t, 2, len(pngPaths[0].Steps), "Path should have 2 steps")
	}

	// PDF should NOT find path to thumbnail (no PDF->resized-png cap)
	pdfPaths := admitted(graph.FindPathsToExactTarget(pdfSource, thumbTarget, false, 5, 10))
	assert.Empty(t, pdfPaths, "Should find NO paths from PDF to thumbnail (type mismatch)")
}

// TEST787: Tests find_paths_to_exact_target() sorts paths by length, preferring shorter ones Verifies that among multiple paths, the shortest is ranked first
func Test787_find_paths_sorting_prefers_shorter(t *testing.T) {
	graph := NewLiveCapFab()
	direct := makeTestCapForGraph("media:format-a", "media:format-c", "direct", "Direct")
	step1 := makeTestCapForGraph("media:format-a", "media:format-b", "step1", "Step 1")
	step2 := makeTestCapForGraph("media:format-b", "media:format-c", "step2", "Step 2")
	graph.AddCap(direct)
	graph.AddCap(step1)
	graph.AddCap(step2)

	source, err := urn.NewMediaUrnFromString("media:format-a")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:format-c")
	require.NoError(t, err)

	graph.SetBookends([]*urn.MediaUrn{source, target})
	paths := admitted(graph.FindPathsToExactTarget(source, target, false, 5, 10))
	assert.GreaterOrEqual(t, len(paths), 2, "Should find at least 2 paths")
	if len(paths) >= 1 {
		assert.Equal(t, 1, len(paths[0].Steps), "Shortest path should be first (1 step)")
		assert.Equal(t, "Direct", paths[0].Steps[0].Title())
	}
}

// makeTaggedTestCapForGraph creates a minimal cap from format-a to format-c
// whose cap URN carries the tags written in tagsText (such as "convert;fast").
func makeTaggedTestCapForGraph(t *testing.T, tagsText, title string) *cap.Cap {
	capUrn, err := urn.NewCapUrnFromString(`cap:` + tagsText + `;in="media:format-a";out="media:format-c"`)
	require.NoError(t, err)
	stdin := "media:format-a"
	mainArg := cap.NewCapArg("media:format-a", "input", true, []cap.ArgSource{{Stdin: &stdin}})
	return cap.NewCapWithArgs(capUrn, title, []string{"test"}, []cap.CapArg{mainArg})
}

// TEST7271: Among paths with as many cap steps, the one whose steps' specificities sum higher comes first, whatever order the caps were added in
func Test7271_paths_of_as_many_steps_are_ordered_by_specificity(t *testing.T) {
	general := makeTaggedTestCapForGraph(t, "convert", "Convert")
	specific := makeTaggedTestCapForGraph(t, "convert;fast", "Convert fast")
	require.Greater(t, specific.Urn.Specificity(), general.Urn.Specificity())

	source, err := urn.NewMediaUrnFromString("media:format-a")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:format-c")
	require.NoError(t, err)

	for _, caps := range [][]*cap.Cap{{general, specific}, {specific, general}} {
		graph := NewLiveCapFab()
		for _, c := range caps {
			graph.AddCap(c)
		}
		graph.SetBookends([]*urn.MediaUrn{source, target})
		paths := admitted(graph.FindPathsToExactTarget(source, target, false, 5, 10))
		require.Equal(t, 2, len(paths), "one path through each cap")
		assert.True(t, paths[0].Steps[0].GetCapUrn().IsEquivalent(specific.Urn),
			"the convert;fast path comes first, got %s", paths[0].Steps[0].GetCapUrn())
	}
}

// TEST7272: Paths equal in cap steps and specificity are ordered by their cap URNs' structure, not by their text or titles
func Test7272_equal_paths_are_ordered_structurally_not_by_text(t *testing.T) {
	// Structurally the tag key `a` comes before `a-x`. As text,
	// `cap:a-x=c;…` sorts before `cap:a=b;…` ('-' < '='), and by title
	// "Alpha" sorts before "Zed": either would put the other path first.
	zed := makeTaggedTestCapForGraph(t, "a=b", "Zed")
	alpha := makeTaggedTestCapForGraph(t, "a-x=c", "Alpha")
	require.Equal(t, zed.Urn.Specificity(), alpha.Urn.Specificity())

	source, err := urn.NewMediaUrnFromString("media:format-a")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:format-c")
	require.NoError(t, err)

	for _, caps := range [][]*cap.Cap{{zed, alpha}, {alpha, zed}} {
		graph := NewLiveCapFab()
		for _, c := range caps {
			graph.AddCap(c)
		}
		graph.SetBookends([]*urn.MediaUrn{source, target})
		paths := admitted(graph.FindPathsToExactTarget(source, target, false, 5, 10))
		require.Equal(t, 2, len(paths), "one path through each cap")
		assert.Equal(t, "Zed", paths[0].Steps[0].Title())
		assert.Equal(t, "Alpha", paths[1].Steps[0].Title())
	}
}

// TEST788: ForEach is only synthesized when is_sequence=true
func Test788_foreach_only_with_sequence_input(t *testing.T) {
	graph := NewLiveCapFab()
	disbind := makeTestCapForGraph("media:document;ext=pdf", "media:page;enc=utf8", "disbind", "Disbind PDF")
	choose := makeTestCapForGraph("media:enc=utf8", "media:decision;enc=utf8;fmt=json;record", "choose", "Make a Decision")
	graph.SyncFromCaps([]*cap.Cap{disbind, choose}, allBookends(t, disbind, choose))
	nodeCount, edgeCount := graph.Stats()
	assert.Equal(t, 2, edgeCount, "Graph should contain exactly 2 Cap edges")
	_ = nodeCount

	source, err := urn.NewMediaUrnFromString("media:document;ext=pdf")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:decision;enc=utf8;fmt=json;record")
	require.NoError(t, err)

	hasForEach := func(paths []*Strand) bool {
		for _, p := range paths {
			for _, s := range p.Steps {
				if s.StepType == StepTypeForEach {
					return true
				}
			}
		}
		return false
	}

	// Scalar input: no ForEach
	scalarPaths := admitted(graph.FindPathsToExactTarget(source, target, false, 10, 20))
	assert.False(t, hasForEach(scalarPaths), "Scalar input should NOT produce ForEach")
	assert.NotEmpty(t, scalarPaths, "Should find direct path disbind → choose")

	// Sequence input: ForEach should appear
	seqPaths := admitted(graph.FindPathsToExactTarget(source, target, true, 10, 20))
	assert.True(t, hasForEach(seqPaths), "Sequence input should produce ForEach step")
}

// TEST8064: a sequence-consuming cap is reached directly from sequence data,
// never through a dangling ForEach boundary. A ForEach followed by a SCALAR cap
// stays legal — that is the map half of the ordinary map-then-fold plan — so the
// invariant is about what may follow the boundary, not about ForEach appearing.
func Test8064_sequence_consumer_never_follows_foreach_directly(t *testing.T) {
	graph := NewLiveCapFab()
	concat := makeTestCapForGraph(
		"media:enc=utf8",
		"media:enc=utf8;ext=txt;text=prose",
		"concat",
		"Concat Text",
	)
	concat.Args[0].IsSequence = true
	graph.AddCap(concat)
	graph.AddCap(makeTestCapForGraph(
		"media:enc=utf8",
		"media:enc=utf8;summary",
		"summarize",
		"Summarize Text",
	))

	source, err := urn.NewMediaUrnFromString("media:enc=utf8;page")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:enc=utf8;ext=txt;text=prose")
	require.NoError(t, err)
	graph.SetBookends([]*urn.MediaUrn{source, target})
	paths := admitted(graph.FindPathsToExactTarget(source, target, true, 4, 20))

	require.NotEmpty(t, paths, "the direct sequence -> concat path must exist")

	direct := false
	for _, path := range paths {
		if len(path.Steps) == 1 && path.Steps[0].StepType == StepTypeCap && path.Steps[0].InputIsSequence {
			direct = true
		}
	}
	assert.True(t, direct, "sequence data must reach the sequence consumer directly, with no boundary")

	for _, path := range paths {
		for i, step := range path.Steps {
			if step.StepType != StepTypeForEach {
				continue
			}
			require.Less(t, i+1, len(path.Steps), "a ForEach boundary must be followed by a cap")
			next := path.Steps[i+1]
			assert.Equal(t, StepTypeCap, next.StepType, "a ForEach boundary must qualify a cap")
			assert.False(t, next.InputIsSequence, "a ForEach boundary must qualify a SCALAR-input cap")
		}
	}
}

// TEST1111: ForEach works for user-provided list sources not in the graph.
// User provides media:list;txt;enc=utf8 with is_sequence=true → ForEach+cap path found.
func Test1111_foreach_for_user_provided_list_source(t *testing.T) {
	graph := NewLiveCapFab()

	// Cap: textable → decision (accepts singular textable)
	makeDecision := makeTestCapForGraph(
		"media:enc=utf8",
		"media:decision;enc=utf8;fmt=json;record",
		"make_decision",
		"Make Decision",
	)
	source, err := urn.NewMediaUrnFromString("media:list;txt;enc=utf8")
	require.NoError(t, err)
	graph.SyncFromCaps([]*cap.Cap{makeDecision}, append(allBookends(t, makeDecision), source))

	target, err := urn.NewMediaUrnFromString("media:decision;enc=utf8;fmt=json;record")
	require.NoError(t, err)

	// User provides multiple files → is_sequence=true
	paths := admitted(graph.FindPathsToExactTarget(source, target, true, 10, 20))

	// Expected path: ForEach → make_decision
	var foundPath *Strand
	for _, p := range paths {
		if len(p.Steps) == 2 &&
			p.Steps[0].StepType == StepTypeForEach &&
			p.Steps[1].StepType == StepTypeCap {
			foundPath = p
			break
		}
	}
	require.NotNil(t, foundPath,
		"Should find path: ForEach → make_decision. User-provided list source media:list;txt;enc=utf8 must be iterable. Found %d paths.",
		len(paths))

	// ForEach step media def should be equivalent to source
	foreachStep := foundPath.Steps[0]
	assert.True(t, foreachStep.MediaDef.IsEquivalent(source), "ForEach MediaDef should be equivalent to source")
}

// TEST1112: Collect is not synthesized during path finding. Reaching a list target type requires the cap itself to output a list type.
func Test1112_no_collect_in_path_finding(t *testing.T) {
	graph := NewLiveCapFab()

	summarize := makeTestCapForGraph(
		"media:enc=utf8",
		"media:summary;enc=utf8",
		"summarize",
		"Summarize",
	)
	graph.SyncFromCaps([]*cap.Cap{summarize}, allBookends(t, summarize))

	source, err := urn.NewMediaUrnFromString("media:enc=utf8")
	require.NoError(t, err)
	// list;summary;textable is a different semantic type — can't reach it
	// without a cap that outputs it or a Collect step (not synthesized)
	target, err := urn.NewMediaUrnFromString("media:list;summary;enc=utf8")
	require.NoError(t, err)

	paths := admitted(graph.FindPathsToExactTarget(source, target, false, 10, 20))
	assert.Empty(t, paths, "Should NOT find path to list type without a cap that produces it")
}

// TEST1113: Multi-cap path without Collect — Collect is not synthesized
func Test1113_multi_cap_path_no_collect(t *testing.T) {
	graph := NewLiveCapFab()

	disbind := makeTestCapForGraph("media:document;ext=pdf", "media:page;enc=utf8", "disbind", "Disbind PDF")
	summarize := makeTestCapForGraph(
		"media:page;enc=utf8",
		"media:summary;enc=utf8",
		"summarize",
		"Summarize Page",
	)
	graph.SyncFromCaps([]*cap.Cap{disbind, summarize}, allBookends(t, disbind, summarize))

	source, err := urn.NewMediaUrnFromString("media:document;ext=pdf")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:summary;enc=utf8")
	require.NoError(t, err)

	paths := admitted(graph.FindPathsToExactTarget(source, target, false, 10, 20))
	require.NotEmpty(t, paths, "Should find direct cap path")
	assert.Equal(t, 2, paths[0].CapStepCount, "Should have 2 cap steps")
}

// TEST1114: Graph stores only Cap edges after sync
func Test1114_graph_stores_only_cap_edges(t *testing.T) {
	graph := NewLiveCapFab()

	caps := []*cap.Cap{
		makeTestCapForGraph("media:document;ext=pdf", "media:page;enc=utf8", "disbind", "Disbind"),
		makeTestCapForGraph("media:page;enc=utf8", "media:summary;enc=utf8", "summarize", "Summarize"),
		makeTestCapForGraph("media:enc=utf8", "media:decision;enc=utf8;fmt=json;record", "decide", "Decide"),
	}
	graph.SyncFromCaps(caps, allBookends(t, caps...))

	assert.Equal(t, 3, len(graph.edges), "Should have exactly 3 Cap edges")
	for _, edge := range graph.edges {
		assert.True(t, edge.IsCap(),
			"Stored edge should be a Cap edge, not a cardinality transition")
	}
}

// TEST1115: ForEach is synthesized when is_sequence=true AND caps can consume items
func Test1115_dynamic_foreach_with_is_sequence(t *testing.T) {
	graph := NewLiveCapFab()

	// Need a cap that accepts the source type for ForEach to be synthesized
	c := makeTestCapForGraph(
		"media:enc=utf8",
		"media:summary;enc=utf8",
		"summarize",
		"Summarize",
	)
	graph.SyncFromCaps([]*cap.Cap{c}, allBookends(t, c))

	source, err := urn.NewMediaUrnFromString("media:enc=utf8")
	require.NoError(t, err)

	edges, outSeqs := graph.getOutgoingEdges(source, true)

	var foreachIdx = -1
	for i, e := range edges {
		if e.Type == EdgeTypeForEach {
			foreachIdx = i
			break
		}
	}
	require.GreaterOrEqual(t, foreachIdx, 0, "Should synthesize ForEach when is_sequence=true and caps exist")
	assert.False(t, outSeqs[foreachIdx], "ForEach should flip is_sequence to false")

	fe := edges[foreachIdx]
	assert.True(t, fe.FromSpec.IsEquivalent(source), "ForEach FromSpec should be the source")
	assert.True(t, fe.ToSpec.IsEquivalent(source), "ForEach ToSpec should be the same URN")
}

// TEST1116: Collect is never synthesized during path finding
func Test1116_collect_never_synthesized(t *testing.T) {
	graph := NewLiveCapFab()

	source, err := urn.NewMediaUrnFromString("media:page;enc=utf8")
	require.NoError(t, err)

	// Neither scalar nor sequence should produce Collect
	edgesScalar, _ := graph.getOutgoingEdges(source, false)
	for _, e := range edgesScalar {
		assert.NotEqual(t, EdgeTypeCollect, e.Type, "Should NOT synthesize Collect for scalar")
	}

	edgesSeq, _ := graph.getOutgoingEdges(source, true)
	for _, e := range edgesSeq {
		assert.NotEqual(t, EdgeTypeCollect, e.Type, "Should NOT synthesize Collect for sequence")
	}
}

// TEST1117: ForEach is NOT synthesized when is_sequence=false
func Test1117_no_foreach_when_not_sequence(t *testing.T) {
	graph := NewLiveCapFab()

	c := makeTestCapForGraph(
		"media:enc=utf8",
		"media:summary;enc=utf8",
		"summarize",
		"Summarize",
	)
	graph.SyncFromCaps([]*cap.Cap{c}, allBookends(t, c))

	source, err := urn.NewMediaUrnFromString("media:enc=utf8")
	require.NoError(t, err)

	edges, _ := graph.getOutgoingEdges(source, false)
	for _, e := range edges {
		assert.NotEqual(t, EdgeTypeForEach, e.Type, "Should NOT synthesize ForEach when is_sequence=false")
	}
}

// TEST1118: ForEach not synthesized without cap consumers even with is_sequence=true
func Test1118_no_foreach_without_cap_consumers(t *testing.T) {
	graph := NewLiveCapFab() // empty graph — no caps

	source, err := urn.NewMediaUrnFromString("media:enc=utf8")
	require.NoError(t, err)

	edges, _ := graph.getOutgoingEdges(source, true)
	for _, e := range edges {
		assert.NotEqual(t, EdgeTypeForEach, e.Type, "Should NOT synthesize ForEach without cap consumers")
	}
}

// TEST1289: Reachable targets never list the source's own type: a round trip offers what the source already is. A→B and B→A list B from A, and not A.
func Test1289_bfs_reachable_excludes_the_source_s_own_type(t *testing.T) {
	graph := NewLiveCapFab()

	// text → integer (coerce)
	cap1 := makeTestCapForGraph(
		"media:enc=utf8",
		"media:integer;numeric",
		"coerce_to_int",
		"Coerce to Integer",
	)
	graph.AddCap(cap1)
	// integer → text (coerce back)
	cap2 := makeTestCapForGraph(
		"media:integer;numeric",
		"media:enc=utf8",
		"coerce_to_text",
		"Coerce to Text",
	)
	graph.AddCap(cap2)
	graph.SetBookends(allBookends(t, cap1, cap2))

	source, err := urn.NewMediaUrnFromString("media:enc=utf8")
	require.NoError(t, err)
	integer, err := urn.NewMediaUrnFromString("media:integer;numeric")
	require.NoError(t, err)

	targets := admitted(graph.GetReachableTargets(source, false, 5))
	hasSelf, hasInteger := false, false
	for _, tgt := range targets {
		hasSelf = hasSelf || tgt.MediaDef.IsEquivalent(source)
		hasInteger = hasInteger || tgt.MediaDef.IsEquivalent(integer)
	}
	assert.False(t, hasSelf, "the source's own type is no target")
	assert.True(t, hasInteger, "what the source becomes is listed")
}

// TEST1290: A route is loop-free: from a type to itself, A→B and B→A give no route, since every route back steps into the source.
func Test1290_iddfs_finds_no_route_back_to_the_source(t *testing.T) {
	graph := NewLiveCapFab()
	graph.AddCap(makeTestCapForGraph("media:a", "media:b", "a_to_b", "A to B"))
	graph.AddCap(makeTestCapForGraph("media:b", "media:a", "b_to_a", "B to A"))

	source, err := urn.NewMediaUrnFromString("media:a")
	require.NoError(t, err)
	b, err := urn.NewMediaUrnFromString("media:b")
	require.NoError(t, err)
	graph.SetBookends([]*urn.MediaUrn{source, b})

	paths := admitted(graph.FindPathsToExactTarget(source, source, false, 5, 100))
	assert.Empty(t, paths, "no loop-free route returns to the source")
}

// TEST1291: a route back to the source's own type is a loop, and no route:
// from one text value, text → integer → text is never found. From a sequence
// of texts, the route that maps over its items gives each item back as text
// inside a map, a node the source is not, so that route is loop-free and
// found.
func Test1291_a_route_back_to_the_sources_own_node_is_a_loop(t *testing.T) {
	graph := NewLiveCapFab()

	// text → integer
	graph.AddCap(makeTestCapForGraph(
		"media:enc=utf8",
		"media:integer;numeric",
		"coerce_to_int",
		"Coerce to Integer",
	))
	// integer → text
	graph.AddCap(makeTestCapForGraph(
		"media:integer;numeric",
		"media:enc=utf8",
		"coerce_to_text",
		"Coerce to Text",
	))

	source, err := urn.NewMediaUrnFromString("media:enc=utf8")
	require.NoError(t, err)

	graph.SetBookends([]*urn.MediaUrn{source})
	one := admitted(graph.FindPathsToExactTarget(source, source, false, 5, 100))
	assert.Empty(t, one, "no loop-free route returns to one text value")
	items := admitted(graph.FindPathsToExactTarget(source, source, true, 5, 100))
	descriptions := make([]string, 0, len(items))
	for _, path := range items {
		descriptions = append(descriptions, path.Description)
	}
	assert.Equal(t, []string{"Coerce to Integer → Coerce to Text"}, descriptions,
		"each item of the sequence, back as text inside the map")
	require.Len(t, items, 1)
	assert.Equal(t, StepTypeForEach, items[0].Steps[0].StepType, "the route maps over the items")
}

// TEST1292: Reachable targets and the path search agree on a cycle: from A in A→B→C→A, B and C are listed and found, and A neither.
func Test1292_bfs_iddfs_agree_on_a_cycle(t *testing.T) {
	graph := NewLiveCapFab()
	graph.AddCap(makeTestCapForGraph("media:a", "media:b", "a_to_b", "A to B"))
	graph.AddCap(makeTestCapForGraph("media:b", "media:c", "b_to_c", "B to C"))
	graph.AddCap(makeTestCapForGraph("media:c", "media:a", "c_to_a", "C to A"))

	media := func(s string) *urn.MediaUrn {
		u, err := urn.NewMediaUrnFromString(s)
		require.NoError(t, err)
		return u
	}
	graph.SetBookends([]*urn.MediaUrn{media("media:a"), media("media:b"), media("media:c")})

	source := media("media:a")
	var listed []string
	for _, tgt := range admitted(graph.GetReachableTargets(source, false, 5)) {
		listed = append(listed, tgt.MediaDef.String())
	}
	sort.Strings(listed)
	assert.Equal(t, []string{"media:b", "media:c"}, listed, "the source's own type is no target")

	for _, target := range []*urn.MediaUrn{media("media:b"), media("media:c")} {
		assert.NotEmpty(t, admitted(graph.FindPathsToExactTarget(source, target, false, 5, 100)), "a listed target has a route: %s", target)
	}
	assert.Empty(t, admitted(graph.FindPathsToExactTarget(source, source, false, 5, 100)))
}

// TEST7229: a node that may have several shapes ends on the bookends its
// shapes are, read complete. A save that gives JSON which may or may not be a
// list and may or may not be a record ends on the four JSON file types, and is
// one target carrying all four; a search for the JSON file type, which holds
// all four, finds the route, and one for the JSON record file does not, since
// the save may give a list or a value. A node one of whose shapes is no file
// type ends on none.
func Test7229_a_node_of_several_shapes_ends_on_each_bookend_it_may_be(t *testing.T) {
	const saved = "media:enc=utf8;ext=json;fmt=json;?list;?record"
	fileTexts := []string{
		"media:enc=utf8;ext=json;fmt=json",
		"media:enc=utf8;ext=json;fmt=json;list",
		"media:enc=utf8;ext=json;fmt=json;record",
		"media:enc=utf8;ext=json;fmt=json;list;record",
	}
	media := func(s string) *urn.MediaUrn {
		u, err := urn.NewMediaUrnFromString(s)
		require.NoError(t, err)
		return u
	}
	mediaOf := func(texts []string) []*urn.MediaUrn {
		out := make([]*urn.MediaUrn, 0, len(texts))
		for _, s := range texts {
			out = append(out, media(s))
		}
		return out
	}
	texts := func(urns []*urn.MediaUrn) []string {
		out := make([]string, 0, len(urns))
		for _, u := range urns {
			out = append(out, u.String())
		}
		return out
	}
	graph := NewLiveCapFab()
	graph.AddCap(makeTestCapForGraph("media:enc=utf8;fmt=json;!ext", saved, "save-as-json", "Save as JSON"))
	source := media("media:enc=utf8;fmt=json;list;record")
	recordFile := media("media:enc=utf8;ext=json;fmt=json;record")

	// The JSON list of records the save is planned from is a file type of
	// this fabric.
	graph.SetBookends(append(mediaOf(fileTexts), source))
	files := sortedDistinctMediaUrns(mediaOf(fileTexts))
	require.Len(t, files, 4)
	assert.True(t, graph.IsBookend(media(saved)))
	assert.Equal(t, texts(files), texts(graph.EndsOn(media(saved))), "one bookend for each shape")

	targets := admitted(graph.GetReachableTargets(source, false, 3))
	require.Len(t, targets, 1, "the save's result is one target, however many file types it may be")
	assert.True(t, targets[0].MediaDef.IsEquivalent(media(saved)), "the target is what the save gives")
	assert.Equal(t, 1, targets[0].MinPathLength, "one save away")
	assert.Equal(t, texts(files), texts(targets[0].Bookends), "it carries every file type it may be")

	paths := admitted(graph.FindPathsToExactTarget(source, media(fileTexts[0]), false, 3, 10))
	require.Len(t, paths, 1, "the route through the save")
	assert.Equal(t, 1, paths[0].CapStepCount)
	assert.True(t, paths[0].TargetMediaUrn.IsEquivalent(media(saved)), "the route gives what the save may be")
	assert.Empty(t, admitted(graph.FindPathsToExactTarget(source, recordFile, false, 3, 10)))

	// Without a file type for JSON that is neither a list nor a record, one of
	// the save's shapes is no file: the node ends on nothing.
	graph.SetBookends(append(mediaOf(fileTexts[1:]), source))
	assert.False(t, graph.IsBookend(media(saved)))
	assert.Empty(t, graph.EndsOn(media(saved)))
	assert.Empty(t, admitted(graph.GetReachableTargets(source, false, 3)))
}

// capOfUrn is a cap of the cap URN capText, taking its input on stdin, as one
// value or, with sequence, as a sequence.
func capOfUrn(t *testing.T, capText, title string, sequence bool) *cap.Cap {
	capUrn, err := urn.NewCapUrnFromString(capText)
	require.NoError(t, err)
	stdin := capUrn.InSpec()
	mainArg := cap.NewCapArg(capUrn.InSpec(), "input", true, []cap.ArgSource{{Stdin: &stdin}})
	mainArg.IsSequence = sequence
	return cap.NewCapWithArgs(capUrn, title, []string{"test"}, []cap.CapArg{mainArg})
}

// jsonRecordGraph is a graph that reads a JSON record file and saves a JSON
// record as one, knowing the file as its one bookend and no live feed; and the
// file.
func jsonRecordGraph(t *testing.T) (*LiveCapFab, *urn.MediaUrn) {
	recordFile, err := urn.NewMediaUrnFromString("media:enc=utf8;ext=json;fmt=json;record")
	require.NoError(t, err)
	graph := NewLiveCapFab()
	graph.SyncFromCaps([]*cap.Cap{
		capOfUrn(t, `cap:in="media:enc=utf8;ext=json;fmt=json;record";out="media:enc=utf8;fmt=json;!list;record;!ext";read-json`, "Read JSON Record", false),
		capOfUrn(t, `cap:in="media:enc=utf8;fmt=json;!list;record;!ext";out="media:enc=utf8;ext=json;fmt=json;record";save-as-json`, "Save as JSON Record", false),
	}, []*urn.MediaUrn{recordFile})
	return graph, recordFile
}

// TEST7281: a plan begins on a file type or on a live feed's content. From a
// model list record, which is no file and which no live feed delivers,
// reachable targets, the path search and the streaming search are refused,
// naming it, and nothing is searched; from a JSON record file they plan as
// before.
func Test7281_a_source_that_is_no_file_type_and_no_feeds_content_is_refused(t *testing.T) {
	media := func(s string) *urn.MediaUrn {
		u, err := urn.NewMediaUrnFromString(s)
		require.NoError(t, err)
		return u
	}
	graph, recordFile := jsonRecordGraph(t)

	models := media("media:enc=utf8;fmt=json;model-list;record")
	assert.True(t, models.Satisfies(media("media:enc=utf8;fmt=json;!list;record;!ext")),
		"the model list takes the save's edge, were it planned from")
	const said = "'media:enc=utf8;fmt=json;model-list;record' is neither a file type nor a live feed's " +
		"content: a plan begins on a media type that lists file extensions, or on what a live feed delivers"
	refused := func(err *PlannerError) {
		require.NotNil(t, err, "the model list is refused")
		assert.Equal(t, ErrSourceNotAFileType, err.Kind)
		assert.Equal(t, said, err.Message)
	}
	for _, isSequence := range []bool{false, true} {
		_, err := graph.GetReachableTargets(models, isSequence, 4)
		refused(err)
		_, err = graph.FindPathsToExactTarget(models, recordFile, isSequence, 4, 10)
		refused(err)
		events := 0
		_, err = graph.FindPathsStreaming(models, recordFile, isSequence, 4, 10, nil, func(PathFindingEvent) { events++ })
		refused(err)
		assert.Equal(t, 0, events, "nothing is searched from a source that is refused")
	}

	routes := admitted(graph.FindPathsToExactTarget(recordFile, recordFile, false, 4, 10))
	assert.Empty(t, routes, "read, then saved, returns to the source's own type")
	admitted(graph.GetReachableTargets(recordFile, false, 4))
}

// TEST7283: the graph of the whole fabric takes a file type to be what its
// media definition says, never what its URN's tags say, and knows what the
// fabric's live feeds deliver. A word list that lists the extension `words`
// and carries no `ext` tag is a file type: a text file reaches it, and a plan
// may begin on it. A log whose URN carries `ext=log` and whose definition
// lists no extensions is no file type and no feed's content: no plan reaches
// it or begins on it. Nor does one begin on a model list, content no feed
// delivers. A market quote, the content of the live market quotes, is planned
// as a sequence.
func Test7283_the_fabrics_file_types_are_the_definitions_that_list_extensions(t *testing.T) {
	mediaUrn := func(s string) *urn.MediaUrn {
		u, err := urn.NewMediaUrnFromString(s)
		require.NoError(t, err)
		return u
	}
	registry := fabric.NewForTest()
	for _, def := range []struct {
		urn        string
		extensions []string
	}{
		{"media:enc=utf8;ext=txt", []string{"txt"}},
		{"media:enc=utf8", nil},
		{"media:enc=utf8;word-list", []string{"words"}},
		{"media:enc=utf8;ext=log", nil},
		{"media:enc=utf8;fmt=json;market-quote;record", nil},
	} {
		if err := registry.AddSpec(media.StoredMediaDef{
			Urn: def.urn, MediaType: "text/plain", Title: def.urn, Version: 1, Extensions: def.extensions,
		}); err != nil {
			panic(err)
		}
	}
	if err := registry.AddSpec(media.StoredMediaDef{
		Urn:       "media:live;market-quotes",
		MediaType: "application/x-live-feed-reference",
		Title:     "Market Quotes Feed",
		Version:   1,
		Metadata:  map[string]interface{}{"direction": "in", "content": "media:enc=utf8;fmt=json;market-quote;record"},
	}); err != nil {
		panic(err)
	}
	registry.AddCapsToCache([]*cap.Cap{
		makeTestCapForGraph("media:enc=utf8", "media:enc=utf8;word-list", "split-words", "Split Words"),
		makeTestCapForGraph("media:enc=utf8", "media:enc=utf8;ext=log", "log-text", "Log Text"),
		makeTestCapForGraph("media:enc=utf8;fmt=json;market-quote;record", "media:enc=utf8;word-list", "quote-words", "Quote Words"),
	})

	fab, err := NewLiveCapFabFromFabric(registry)
	require.NoError(t, err, "the fabric is read")

	textFile := mediaUrn("media:enc=utf8;ext=txt")
	wordList := mediaUrn("media:enc=utf8;word-list")
	log := mediaUrn("media:enc=utf8;ext=log")
	quote := mediaUrn("media:enc=utf8;fmt=json;market-quote;record")
	models := mediaUrn("media:enc=utf8;fmt=json;model-list;record")
	var reached []string
	for _, target := range admitted(fab.GetReachableTargets(textFile, false, 4)) {
		reached = append(reached, target.MediaDef.String())
	}
	assert.Equal(t, []string{wordList.String()}, reached, "a text file becomes a word list, and no log")
	assert.False(t, admitted(fab.AdmitsSource(wordList, false)), "a word list lists the extension `words`; a file is planned as asked")
	for _, content := range []*urn.MediaUrn{log, models} {
		for _, isSequence := range []bool{false, true} {
			_, refusal := fab.AdmitsSource(content, isSequence)
			require.NotNil(t, refusal, "%s is no file type and no feed delivers it", content)
			assert.Equal(t, ErrSourceNotAFileType, refusal.Kind)
		}
	}
	assert.True(t, admitted(fab.AdmitsSource(quote, false)), "a live feed's content is planned as a sequence")
}

// TEST7292: the graph lists its bookends, the file types a plan may begin on:
// in the whole fabric's graph, a text file and the JSON record file a cap
// gives, the definitions that list extensions, and neither a log whose URN
// carries `ext=log` and whose definition lists none, nor a JSON record, a
// model list or a market quote.
func Test7292_a_graph_lists_its_bookends(t *testing.T) {
	const textFile = "media:enc=utf8;ext=txt"
	const recordFile = "media:enc=utf8;ext=json;fmt=json;record"
	const record = "media:enc=utf8;fmt=json;!list;record;!ext"
	const log = "media:enc=utf8;ext=log"
	const modelList = "media:enc=utf8;fmt=json;model-list;record"
	const quote = "media:enc=utf8;fmt=json;market-quote;record"
	registry := fabric.NewForTest()
	for _, def := range []struct {
		urn        string
		extensions []string
	}{
		{textFile, []string{"txt"}},
		{recordFile, []string{"json"}},
		{record, nil},
		{log, nil},
		{modelList, nil},
		{quote, nil},
	} {
		require.NoError(t, registry.AddSpec(media.StoredMediaDef{
			Urn: def.urn, MediaType: "text/plain", Title: def.urn, Version: 1, Extensions: def.extensions,
		}), "the registry cache holds the test media def")
	}
	registry.AddCapsToCache([]*cap.Cap{
		makeTestCapForGraph(record, recordFile, "save-json", "Save as JSON Record"),
		makeTestCapForGraph(textFile, log, "log-text", "Log Text"),
		makeTestCapForGraph(modelList, record, "model-record", "Model Record"),
		makeTestCapForGraph(quote, record, "quote-record", "Quote Record"),
	})

	fab, err := NewLiveCapFabFromFabric(registry)
	require.NoError(t, err, "the fabric is read")

	var expected []*urn.MediaUrn
	for _, s := range []string{recordFile, textFile} {
		u, parseErr := urn.NewMediaUrnFromString(s)
		require.NoError(t, parseErr)
		expected = append(expected, u)
	}
	var want, listed []string
	for _, u := range sortedDistinctMediaUrns(expected) {
		want = append(want, u.String())
	}
	for _, u := range fab.Bookends() {
		listed = append(listed, u.String())
	}
	assert.Equal(t, want, listed, "the definitions that list extensions, in structural order")
}

// TEST7434: a rebuild fetches every advertised cap's definition the cache does not hold before it builds the graph, and the fetch writes it to the cache: the graph holds the cap, its cache file is there for the next run, and a cap the manifest defines no definition of is dropped.
func Test7434_a_rebuild_fetches_and_caches_the_definitions_it_lacks(t *testing.T) {
	const inputUrn = "media:enc=utf8;fetch-7434-in"
	const outputUrn = "media:enc=utf8;fetch-7434-out"
	fetched := makeTestCapForGraph(inputUrn, outputUrn, "fetch-7434", "Fetched")
	fetched.Outputs = []cap.CapOutput{*cap.NewCapOutput(outputUrn, "output", "the output")}
	fetched.Version = 1
	unknown := makeTestCapForGraph(inputUrn, outputUrn, "unknown-7434", "Unknown")
	body, err := json.Marshal(fetched)
	require.NoError(t, err)
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !strings.Contains(req.URL.Path, "/caps/") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(body)
	}))
	t.Cleanup(stub.Close)

	registry := fabric.NewForTestWithConfig(fabric.DefaultConfig().WithAnchor(stub.URL))
	for _, mediaUrn := range []string{inputUrn, outputUrn} {
		require.NoError(t, registry.AddSpec(media.StoredMediaDef{Urn: mediaUrn, MediaType: "text/plain", Title: mediaUrn, Version: 1}))
	}
	registry.PinCapForTest(fetched.Urn.String(), 1)
	cacheFile := registry.CapCacheFileForTest(fetched.Urn.String(), 1)
	_ = os.Remove(cacheFile)
	t.Cleanup(func() { _ = os.Remove(cacheFile) })

	graph := NewLiveCapFab()
	require.NoError(t, graph.SyncFromCapUrns([]string{standard.CapIdentity, fetched.Urn.String(), unknown.Urn.String()}, registry))
	assert.Equal(t, 1, len(graph.edges), "the fetched cap is in the graph, the one the manifest does not define is dropped")
	_, statErr := os.Stat(cacheFile)
	assert.NoError(t, statErr, "the fetched definition is in the cache for the next run")
}

// TEST7286: a graph synced from the caps cartridges advertise takes its
// bookends from the registry, not from what the media cache holds. A file
// type the manifest publishes and nothing has fetched yet is admitted as a
// source, its definition fetched, and the cap from it reaches the file type
// it gives.
func Test7286_a_synced_graph_plans_from_a_file_type_the_cache_does_not_hold(t *testing.T) {
	const draftUrn = "media:enc=utf8;ext=tdraft;test-draft"
	const outputUrn = "media:enc=utf8;ext=txt;test-output;text=prose"
	draft, err := urn.NewMediaUrnFromString(draftUrn)
	require.NoError(t, err)
	output, err := urn.NewMediaUrnFromString(outputUrn)
	require.NoError(t, err)
	draftDef, err := json.Marshal(media.StoredMediaDef{
		Urn: draft.String(), MediaType: "text/plain", Title: "Test Draft", Version: 1, Extensions: []string{"tdraft"},
	})
	require.NoError(t, err)
	// The draft is the one media definition the registry is asked for: the
	// output and the cap are cached.
	var served atomic.Int32
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !strings.Contains(req.URL.Path, "/media/") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		served.Add(1)
		_, _ = w.Write(draftDef)
	}))
	t.Cleanup(stub.Close)

	registry := fabric.NewForTestWithConfig(fabric.DefaultConfig().WithAnchor(stub.URL))
	registry.PinMediaDefForTest(draftUrn, 1)
	if err := registry.AddSpec(media.StoredMediaDef{
		Urn: outputUrn, MediaType: "text/plain", Title: "Test Output", Version: 1, Extensions: []string{"txt"},
	}); err != nil {
		panic(err)
	}
	render := makeTestCapForGraph(draftUrn, outputUrn, "render-draft", "Render Draft")
	registry.AddCapsToCache([]*cap.Cap{render})

	graph := NewLiveCapFab()
	require.NoError(t, graph.SyncFromCapUrns([]string{render.Urn.String()}, registry), "the registry gives the fabric's file types")
	assert.Equal(t, int32(1), served.Load(), "the draft's definition is fetched")
	assert.False(t, admitted(graph.AdmitsSource(draft, false)), "a file type the registry publishes, cached or not, is planned as asked")
	var reached []string
	for _, target := range admitted(graph.GetReachableTargets(draft, false, 4)) {
		reached = append(reached, target.MediaDef.String())
	}
	assert.Equal(t, []string{output.String()}, reached, "a draft is rendered as text")
}

// TEST7284: a plan begins on a live feed's content as a sequence. A market
// quote record, the content of the fabric's live market quotes, reaches the
// JSON record file each quote is saved as, and asked as one value it is
// planned as a sequence all the same.
func Test7284_a_live_feeds_content_is_planned_as_a_sequence(t *testing.T) {
	graph, recordFile := jsonRecordGraph(t)
	quote, parseErr := urn.NewMediaUrnFromString("media:enc=utf8;fmt=json;market-quote;record")
	require.NoError(t, parseErr)
	_, err := graph.GetReachableTargets(quote, true, 4)
	require.NotNil(t, err, "a graph told no live feed refuses the quote")
	assert.Equal(t, ErrSourceNotAFileType, err.Kind)

	graph.SetLiveContents([]*urn.MediaUrn{quote})
	assert.True(t, admitted(graph.AdmitsSource(quote, false)), "one quote is planned as a sequence")
	assert.False(t, admitted(graph.AdmitsSource(recordFile, false)), "a file is planned as asked")
	asASequence := admitted(graph.GetReachableTargets(quote, true, 4))
	require.Len(t, asASequence, 1, "each quote saved as a JSON record file")
	assert.True(t, asASequence[0].MediaDef.IsEquivalent(recordFile), "the target is %s", asASequence[0].MediaDef)
	// What a target is, told by its parsed URNs, never by the objects that hold them.
	described := func(targets []ReachableTargetInfo) []string {
		var texts []string
		for _, target := range targets {
			var bookends []string
			for _, bookend := range target.Bookends {
				bookends = append(bookends, bookend.String())
			}
			texts = append(texts, fmt.Sprintf("%s %v %v %d %d", target.MediaDef, bookends, target.Output, target.MinPathLength, target.PathCount))
		}
		return texts
	}
	assert.Equal(t, described(asASequence), described(admitted(graph.GetReachableTargets(quote, false, 4))), "one quote is planned as a sequence")

	routes := admitted(graph.FindPathsToExactTarget(quote, recordFile, true, 4, 10))
	assert.Len(t, routes, 1, "each quote is saved")
	steps := func(routes []*Strand) [][]string {
		var texts [][]string
		for _, route := range routes {
			var routeSteps []string
			for _, step := range route.Steps {
				routeSteps = append(routeSteps, fmt.Sprintf("%v %s -> %s", step.StepType, step.FromSpec, step.ToSpec))
			}
			texts = append(texts, routeSteps)
		}
		return texts
	}
	assert.Equal(t, steps(routes), steps(admitted(graph.FindPathsToExactTarget(quote, recordFile, false, 4, 10))),
		"one quote is planned as a sequence")
	streamed := 0
	admitted(graph.FindPathsStreaming(quote, recordFile, false, 4, 10, nil, func(PathFindingEvent) { streamed++ }))
	assert.Greater(t, streamed, 0, "the streaming search plans one quote too")
}

// TEST7277: A patch cap's edge gives what it was sent with its change, not its declared output: JSON to YAML sent a JSON list of records file gives a YAML list of records, no file, which the save of a YAML list of records takes
func Test7277_a_patch_edge_gives_what_it_was_sent_with_its_change(t *testing.T) {
	graph := NewLiveCapFab()
	graph.AddCap(capOfUrn(t, `cap:convert-format;effect=patch;in="media:enc=utf8;fmt=json";json-to-yaml;out="media:enc=utf8;fmt=yaml;!ext"`, "Convert JSON to YAML", false))
	graph.AddCap(capOfUrn(t, `cap:in="media:enc=utf8;fmt=yaml;list;record;!ext";out="media:enc=utf8;ext=yaml;fmt=yaml;list;record";save-as-yaml`, "Save as YAML List of Records", false))
	source, err := urn.NewMediaUrnFromString("media:enc=utf8;ext=json;fmt=json;list;record")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:enc=utf8;ext=yaml;fmt=yaml;list;record")
	require.NoError(t, err)
	graph.SetBookends([]*urn.MediaUrn{source, target})

	routes := admitted(graph.FindPathsToExactTarget(source, target, false, 4, 10))
	require.Len(t, routes, 1, "JSON to YAML, then the save")
	assert.Equal(t, 2, routes[0].CapStepCount)
	converted := routes[0].Steps[0].ToSpec
	expected, err := urn.NewMediaUrnFromString("media:enc=utf8;!ext;fmt=yaml;list;record")
	require.NoError(t, err)
	assert.True(t, converted.IsEquivalent(expected), "the patch gives a YAML list of records, no file, not %s", converted)
}

// jsonSavesGraph is the graph a YAML record is planned to a JSON file in, as
// the fabric declares its caps: YAML to JSON (a patch, keeping the record),
// the merge of YAML mappings into a JSON array (taking a sequence), and the
// four JSON saves, with the file types they read and write as bookends.
func jsonSavesGraph(t *testing.T) *LiveCapFab {
	graph := NewLiveCapFab()
	graph.AddCap(capOfUrn(t, `cap:convert-format;effect=patch;in="media:enc=utf8;fmt=yaml";out="media:enc=utf8;fmt=json;!ext";yaml-to-json`, "Convert YAML to JSON", false))
	graph.AddCap(capOfUrn(t, `cap:collect-yaml-mappings-to-json-array;in="media:enc=utf8;fmt=yaml;!list;record";out="media:enc=utf8;fmt=json;list;record"`, "Merge YAML Mappings into JSON Array", true))
	graph.AddCap(capOfUrn(t, `cap:in="media:enc=utf8;fmt=json;!ext";out="media:enc=utf8;ext=json;fmt=json;?list;?record";save-as-json`, "Save as JSON", false))
	graph.AddCap(capOfUrn(t, `cap:in="media:enc=utf8;fmt=json;!list;!record;!ext";out="media:enc=utf8;ext=json;fmt=json";save-as-json`, "Save as JSON Value", false))
	graph.AddCap(capOfUrn(t, `cap:in="media:enc=utf8;fmt=json;!list;record;!ext";out="media:enc=utf8;ext=json;fmt=json;record";save-as-json`, "Save as JSON Record", false))
	graph.AddCap(capOfUrn(t, `cap:in="media:enc=utf8;fmt=json;list;record;!ext";out="media:enc=utf8;ext=json;fmt=json;list;record";save-as-json`, "Save as JSON List of Records", false))
	var bookends []*urn.MediaUrn
	for _, text := range []string{
		"media:enc=utf8;ext=yaml;fmt=yaml;record",
		"media:enc=utf8;ext=json;fmt=json",
		"media:enc=utf8;ext=json;fmt=json;list",
		"media:enc=utf8;ext=json;fmt=json;record",
		"media:enc=utf8;ext=json;fmt=json;list;record",
	} {
		u, err := urn.NewMediaUrnFromString(text)
		require.NoError(t, err)
		bookends = append(bookends, u)
	}
	graph.SetBookends(bookends)
	return graph
}

// lastTitles are the titles of the routes' last steps, in order.
func lastTitles(routes []*Strand) []string {
	titles := make([]string, 0, len(routes))
	for _, route := range routes {
		titles = append(titles, route.Steps[len(route.Steps)-1].Title())
	}
	return titles
}

// TEST7275: A target is a search over what routes give: from a YAML record, every route whose output is inside the JSON file type reaches it, listed nearest to what was asked first, each with what it gives
func Test7275_routes_to_a_target_are_every_route_inside_it_nearest_first(t *testing.T) {
	graph := jsonSavesGraph(t)
	source, err := urn.NewMediaUrnFromString("media:enc=utf8;ext=yaml;fmt=yaml;record")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:enc=utf8;ext=json;fmt=json")
	require.NoError(t, err)

	routes := admitted(graph.FindPathsToExactTarget(source, target, false, 4, 50))
	titles := lastTitles(routes)
	at := func(title string) int {
		for i, t := range titles {
			if t == title {
				return i
			}
		}
		return -1
	}
	generic, record, listOfRecords := at("Save as JSON"), at("Save as JSON Record"), at("Save as JSON List of Records")
	require.True(t, generic >= 0 && record >= 0 && listOfRecords >= 0, "a route ends with each save: %v", titles)
	assert.True(t, generic < record && record < listOfRecords,
		"the generic save (as specific as the target), then the record save, then the list-of-records save: %v", titles)
	for _, route := range routes {
		gives := route.Steps[len(route.Steps)-1].ToSpec
		assert.True(t, gives.Satisfies(target), "%s is inside %s", gives, target)
		assert.True(t, route.TargetMediaUrn.IsEquivalent(gives), "the route names what it gives, %s, not %s", gives, route.TargetMediaUrn)
	}
}

// TEST7276: A route whose output may fall outside the target does not reach it: none from a YAML record reaches a JSON file that is neither a list nor a record, and the generic save does not reach a JSON record file, which the record save does
func Test7276_a_route_that_may_give_more_than_was_asked_does_not_reach_it(t *testing.T) {
	graph := jsonSavesGraph(t)
	source, err := urn.NewMediaUrnFromString("media:enc=utf8;ext=yaml;fmt=yaml;record")
	require.NoError(t, err)

	plain, err := urn.NewMediaUrnFromString("media:enc=utf8;ext=json;fmt=json;!list;!record")
	require.NoError(t, err)
	assert.Empty(t, lastTitles(admitted(graph.FindPathsToExactTarget(source, plain, false, 4, 50))),
		"no save of a YAML record's content gives JSON that is surely neither a list nor a record")

	recordFile, err := urn.NewMediaUrnFromString("media:enc=utf8;ext=json;fmt=json;record")
	require.NoError(t, err)
	titles := lastTitles(admitted(graph.FindPathsToExactTarget(source, recordFile, false, 4, 50)))
	assert.Contains(t, titles, "Save as JSON Record")
	assert.NotContains(t, titles, "Save as JSON",
		"the generic save may write a list or a value, so it does not reach a JSON record file")
}

// TEST7428: A route may pass through a node inside the target before its end: with a → t1 and t1 → t2, both inside the target and both file types, the route to t1 and the route on to t2 are both found, the shorter first
func Test7428_a_route_passes_through_a_node_inside_the_target(t *testing.T) {
	media := func(s string) *urn.MediaUrn {
		u, err := urn.NewMediaUrnFromString(s)
		require.NoError(t, err)
		return u
	}
	graph := NewLiveCapFab()
	graph.AddCap(makeTestCapForGraph("media:a", "media:t;one", "a_to_t1", "A to T1"))
	graph.AddCap(makeTestCapForGraph("media:t;one", "media:t;two", "t1_to_t2", "T1 to T2"))
	graph.SetBookends([]*urn.MediaUrn{media("media:a"), media("media:t;one"), media("media:t;two")})

	routes := admitted(graph.FindPathsToExactTarget(media("media:a"), media("media:t"), false, 4, 10))
	require.Len(t, routes, 2, "both routes are found")
	assert.True(t, routes[0].TargetMediaUrn.IsEquivalent(media("media:t;one")))
	assert.Equal(t, 1, routes[0].CapStepCount)
	assert.True(t, routes[1].TargetMediaUrn.IsEquivalent(media("media:t;two")))
	assert.Equal(t, 2, routes[1].CapStepCount)
}

// TEST7429: What a source can become is one target per node: from a YAML record, the generic JSON save's result is listed once, carrying the four JSON file types it may be, and its route is not counted toward the JSON record file, which only the record save gives
func Test7429_a_reached_node_is_one_target_carrying_its_bookends(t *testing.T) {
	media := func(s string) *urn.MediaUrn {
		u, err := urn.NewMediaUrnFromString(s)
		require.NoError(t, err)
		return u
	}
	graph := jsonSavesGraph(t)
	source := media("media:enc=utf8;ext=yaml;fmt=yaml;record")
	targets := admitted(graph.GetReachableTargets(source, false, 4))

	saved := media("media:enc=utf8;ext=json;fmt=json;?list;?record")
	recordFile := media("media:enc=utf8;ext=json;fmt=json;record")
	var generic, record []ReachableTargetInfo
	for _, target := range targets {
		if target.MediaDef.IsEquivalent(saved) {
			generic = append(generic, target)
		}
		if target.MediaDef.IsEquivalent(recordFile) {
			record = append(record, target)
		}
		assert.False(t, target.MediaDef.IsEquivalent(source), "the source's own type is no target")
	}
	require.Len(t, generic, 1, "the generic save's result is listed once")
	files := sortedDistinctMediaUrns([]*urn.MediaUrn{
		media("media:enc=utf8;ext=json;fmt=json"),
		media("media:enc=utf8;ext=json;fmt=json;list"),
		recordFile,
		media("media:enc=utf8;ext=json;fmt=json;list;record"),
	})
	var bookendTexts, fileTexts []string
	for _, b := range generic[0].Bookends {
		bookendTexts = append(bookendTexts, b.String())
	}
	for _, f := range files {
		fileTexts = append(fileTexts, f.String())
	}
	assert.Equal(t, fileTexts, bookendTexts, "with every JSON file type it may be")
	require.Len(t, record, 1, "the record save's result is its own target")
	assert.Equal(t, 1, record[0].PathCount, "only the record save's route reaches it")
}

// TEST7430: A route ends on a file type, whatever its target: from a YAML record to JSON content (media:enc=utf8;fmt=json), every route found ends in a save, giving a JSON file type, and none ends on the JSON record content the conversion gives, which no file holds
func Test7430_a_route_to_content_ends_in_a_save(t *testing.T) {
	media := func(s string) *urn.MediaUrn {
		u, err := urn.NewMediaUrnFromString(s)
		require.NoError(t, err)
		return u
	}
	graph := jsonSavesGraph(t)
	source := media("media:enc=utf8;ext=yaml;fmt=yaml;record")
	routes := admitted(graph.FindPathsToExactTarget(source, media("media:enc=utf8;fmt=json"), false, 4, 50))
	require.NotEmpty(t, routes, "the saves of the converted JSON reach the target")
	content := media("media:enc=utf8;fmt=json;record;!ext")
	for _, route := range routes {
		assert.True(t, graph.IsBookend(route.TargetMediaUrn), "%s ends on a file type: %s", route.Description, route.TargetMediaUrn)
		assert.True(t, strings.HasPrefix(route.Steps[len(route.Steps)-1].Title(), "Save as JSON"), "%s ends in a save", route.Description)
		assert.False(t, route.TargetMediaUrn.IsEquivalent(content), "no route ends on JSON content no file holds")
	}
}

// TEST1293: IDDFS round-trip does not produce paths with 0 cap steps. Identity-only round trips (no real transformation) must be excluded.
func Test1293_roundtrip_requires_cap_steps(t *testing.T) {
	graph := NewLiveCapFab()

	// Only one direction — no round trip possible
	graph.AddCap(makeTestCapForGraph("media:a", "media:b", "a_to_b", "A to B"))

	source, err := urn.NewMediaUrnFromString("media:a")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:a")
	require.NoError(t, err)

	graph.SetBookends([]*urn.MediaUrn{source})
	paths := admitted(graph.FindPathsToExactTarget(source, target, false, 5, 100))
	assert.Empty(t, paths, "No round-trip should exist when there's no return edge. Got %d paths.", len(paths))
}

// TEST789: Tests that caps loaded from JSON have correct in_spec/out_spec
func Test789_cap_from_json_has_valid_specs(t *testing.T) {
	jsonStr := `{"urn":"cap:in=\"media:document;ext=pdf\";disbind;out=\"media:disbound-page;enc=utf8\"","aliases":["disbind"],"title":"Disbind PDF","args":[{"media_urn":"media:document;ext=pdf","name":"input","required":true,"sources":[{"stdin":"media:document;ext=pdf"}]}],"outputs":[{"media_urn":"media:disbound-page;enc=utf8","name":"output","output_description":"output"}]}`

	var c cap.Cap
	err := json.Unmarshal([]byte(jsonStr), &c)
	require.NoError(t, err, "Failed to parse cap JSON")

	inSpec := c.Urn.InSpec()
	outSpec := c.Urn.OutSpec()

	assert.NotEmpty(t, inSpec, "in_spec should not be empty")
	assert.NotEmpty(t, outSpec, "out_spec should not be empty")
	assert.Equal(t, "media:document;ext=pdf", inSpec)
	assert.Contains(t, outSpec, "disbound-page")
}

// TEST790: Tests identity_urn is specific and doesn't match everything
func Test790_identity_urn_is_specific(t *testing.T) {
	identityUrn, err := urn.NewCapUrnWithEffect("media:", "media:", string(urn.CapEffectNone), map[string]taggedurn.Constraint{})
	require.NoError(t, err)

	assert.Equal(t, "media:", identityUrn.InSpec())
	assert.Equal(t, "media:", identityUrn.OutSpec())
	assert.Equal(t, urn.CapEffectNone, identityUrn.Effect())

	// A specific cap should NOT be equivalent to identity
	specificCap, err := urn.NewCapUrnFromString(`cap:in="media:document;ext=pdf";disbind;out="media:disbound-page;enc=utf8"`)
	require.NoError(t, err)

	assert.False(t, specificCap.IsEquivalent(identityUrn),
		"A specific disbind cap should NOT be equivalent to identity")
}

// TEST1150: Adding one cap creates one edge and makes its output reachable in one step.
func Test1150_add_cap_and_basic_traversal(t *testing.T) {
	graph := NewLiveCapFab()
	c := makeTestCapForGraph("media:document;ext=pdf", "media:digitized", "extract_text", "Extract Text")
	graph.AddCap(c)
	graph.SetBookends(allBookends(t, c))

	nodeCount, edgeCount := graph.Stats()
	assert.Equal(t, 1, edgeCount)
	assert.Equal(t, 2, nodeCount)

	source, err := urn.NewMediaUrnFromString("media:document;ext=pdf")
	require.NoError(t, err)
	targets := admitted(graph.GetReachableTargets(source, false, 5))

	digitizedText, err := urn.NewMediaUrnFromString("media:digitized")
	require.NoError(t, err)

	var found *ReachableTargetInfo
	for i := range targets {
		if targets[i].MediaDef.IsEquivalent(digitizedText) {
			found = &targets[i]
			break
		}
	}
	require.NotNil(t, found, "digitized-text should be reachable")
	assert.Equal(t, 1, found.MinPathLength)
}

// TEST7216: a source is read complete: a JSON record file, which does not
// mention `list`, takes the edge of a cap whose input refuses lists, though as
// a type it may be a list; a JSON list does not.
func Test7216_a_source_takes_an_edge_it_satisfies(t *testing.T) {
	graph := NewLiveCapFab()
	c := makeTestCapForGraph("media:enc=utf8;fmt=json;record;!list", "media:enc=utf8;fmt=yaml;record", "record-to-yaml", "Record To YAML")
	graph.AddCap(c)

	media := func(s string) *urn.MediaUrn {
		m, err := urn.NewMediaUrnFromString(s)
		require.NoError(t, err)
		return m
	}
	yaml := media("media:enc=utf8;fmt=yaml;record")
	record := media("media:enc=utf8;ext=json;fmt=json;record")
	graph.SetBookends(append(allBookends(t, c), record, media("media:enc=utf8;ext=json;fmt=json;list;record")))
	assert.False(t, record.ConformsTo(media("media:enc=utf8;fmt=json;record;!list")), "as a type the file may be a list")

	reaches := func(source *urn.MediaUrn) *ReachableTargetInfo {
		targets := admitted(graph.GetReachableTargets(source, false, 5))
		for i := range targets {
			if targets[i].MediaDef.IsEquivalent(yaml) {
				return &targets[i]
			}
		}
		return nil
	}
	found := reaches(record)
	require.NotNil(t, found, "the record file takes the edge to YAML")
	assert.Equal(t, 1, found.MinPathLength)
	assert.Len(t, admitted(graph.FindPathsToExactTarget(record, yaml, false, 5, 10)), 1)

	assert.Nil(t, reaches(media("media:enc=utf8;ext=json;fmt=json;list;record")), "a list does not take an edge that refuses lists")
}

// TEST7219: the exact-path search steps only into states the target is
// reachable from. Twelve kinds of dead-end data, each convertible into every
// other, give hundreds of millions of routes within eight steps; the one route
// to the target is six steps long and is found without walking them.
func Test7219_search_skips_branches_that_cannot_reach_the_target(t *testing.T) {
	graph := NewLiveCapFab()
	dead := func(n int) string { return fmt.Sprintf("media:dead;n=%d", n) }
	route := func(n int) string { return fmt.Sprintf("media:route;n=%d", n) }
	for n := 0; n < 12; n++ {
		graph.AddCap(makeTestCapForGraph("media:start", dead(n), fmt.Sprintf("into-dead-%d", n), "Into Dead"))
		for m := 0; m < 12; m++ {
			if m != n {
				graph.AddCap(makeTestCapForGraph(dead(n), dead(m), fmt.Sprintf("dead-%d-to-%d", n, m), "Dead To Dead"))
			}
		}
	}
	graph.AddCap(makeTestCapForGraph("media:start", route(1), "route-1", "Route 1"))
	for n := 1; n < 5; n++ {
		graph.AddCap(makeTestCapForGraph(route(n), route(n+1), fmt.Sprintf("route-%d", n+1), "Route"))
	}
	graph.AddCap(makeTestCapForGraph(route(5), "media:finish", "finish", "Finish"))

	start, err := urn.NewMediaUrnFromString("media:start")
	require.NoError(t, err)
	finish, err := urn.NewMediaUrnFromString("media:finish")
	require.NoError(t, err)
	graph.SetBookends([]*urn.MediaUrn{start, finish})
	paths := admitted(graph.FindPathsToExactTarget(start, finish, false, 8, 10))
	require.Len(t, paths, 1, "the one route is found")
	assert.Equal(t, 6, paths[0].CapStepCount)

	distances := graph.distancesToExactTarget(start, graph.ask(finish), false, 8)
	require.NotNil(t, distances)
	deadThree, err := urn.NewMediaUrnFromString(dead(3))
	require.NoError(t, err)
	_, deadReaches := distances[searchState{canonical: deadThree.String()}]
	assert.False(t, deadReaches, "dead-end data cannot reach the target")
	assert.Equal(t, 6, distances[searchState{canonical: start.String()}])
	assert.Nil(t, graph.distancesToExactTarget(finish, graph.ask(start), false, 8))
}

// TEST1151: A target is reached by every route giving something inside it, the nearest first: a singular result is reached by the singular route and then the list route, a list result only by the list route.
func Test1151_a_target_is_reached_by_every_route_inside_it(t *testing.T) {
	singular, err := urn.NewMediaUrnFromString("media:analysis-result")
	require.NoError(t, err)
	list, err := urn.NewMediaUrnFromString("media:analysis-result;list")
	require.NoError(t, err)

	// These should NOT be equivalent
	assert.False(t, singular.IsEquivalent(list), "singular and list should NOT be equivalent")
	assert.False(t, list.IsEquivalent(singular), "list and singular should NOT be equivalent")

	graph := NewLiveCapFab()

	// pdf → result (singular)
	cap1 := makeTestCapForGraph("media:document;ext=pdf", "media:analysis-result", "analyze", "Analyze PDF")
	graph.AddCap(cap1)

	// pdf → result;list (plural)
	cap2 := makeTestCapForGraph("media:document;ext=pdf", "media:analysis-result;list", "analyze_multi", "Analyze PDF Multi")
	graph.AddCap(cap2)

	source, err := urn.NewMediaUrnFromString("media:document;ext=pdf")
	require.NoError(t, err)

	firstTitles := func(routes []*Strand) []string {
		titles := make([]string, 0, len(routes))
		for _, route := range routes {
			titles = append(titles, route.Steps[0].Title())
		}
		return titles
	}

	// The singular target, read open, holds the list as well: both routes
	// reach it, the one giving exactly what was asked first.
	targetSingular, err := urn.NewMediaUrnFromString("media:analysis-result")
	require.NoError(t, err)
	graph.SetBookends([]*urn.MediaUrn{source, singular, list})
	assert.Equal(t, []string{"Analyze PDF", "Analyze PDF Multi"},
		firstTitles(admitted(graph.FindPathsToExactTarget(source, targetSingular, false, 5, 10))), "the nearest route first")

	// The list target does not hold a result that is no list: only the list
	// route reaches it.
	targetPlural, err := urn.NewMediaUrnFromString("media:analysis-result;list")
	require.NoError(t, err)
	assert.Equal(t, []string{"Analyze PDF Multi"},
		firstTitles(admitted(graph.FindPathsToExactTarget(source, targetPlural, false, 5, 10))), "only the route giving a list")
}

// TEST1152: Path finding returns the expected two-cap chain through an intermediate media type.
func Test1152_multi_step_path(t *testing.T) {
	graph := NewLiveCapFab()

	cap1 := makeTestCapForGraph("media:document;ext=pdf", "media:digitized", "extract", "Extract")
	cap2 := makeTestCapForGraph("media:digitized", "media:summary-text", "summarize", "Summarize")
	graph.AddCap(cap1)
	graph.AddCap(cap2)

	source, err := urn.NewMediaUrnFromString("media:document;ext=pdf")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:summary-text")
	require.NoError(t, err)

	graph.SetBookends([]*urn.MediaUrn{source, target})
	paths := admitted(graph.FindPathsToExactTarget(source, target, false, 5, 10))
	require.Equal(t, 1, len(paths))
	assert.Equal(t, 2, paths[0].TotalSteps)
	assert.Equal(t, "Extract", paths[0].Steps[0].Title())
	assert.Equal(t, "Summarize", paths[0].Steps[1].Title())
}

// TEST1153: Repeated path searches return the same path order for the same graph and target.
func Test1153_deterministic_ordering(t *testing.T) {
	graph := NewLiveCapFab()

	cap1 := makeTestCapForGraph("media:document;ext=pdf", "media:digitized", "extract_a", "Extract A")
	cap2 := makeTestCapForGraph("media:document;ext=pdf", "media:digitized", "extract_b", "Extract B")
	graph.AddCap(cap1)
	graph.AddCap(cap2)

	source, err := urn.NewMediaUrnFromString("media:document;ext=pdf")
	require.NoError(t, err)
	target, err := urn.NewMediaUrnFromString("media:digitized")
	require.NoError(t, err)

	graph.SetBookends([]*urn.MediaUrn{source})
	paths1 := admitted(graph.FindPathsToExactTarget(source, target, false, 5, 10))
	paths2 := admitted(graph.FindPathsToExactTarget(source, target, false, 5, 10))

	require.Equal(t, len(paths1), len(paths2))
	for i := range paths1 {
		u1 := paths1[i].Steps[0].CapUrnVal
		u2 := paths2[i].Steps[0].CapUrnVal
		require.NotNil(t, u1)
		require.NotNil(t, u2)
		assert.True(t, u1.IsEquivalent(u2),
			"determinism: first cap URN differs across runs: %s vs %s", u1, u2)
	}
}

// TEST1154: Syncing from caps replaces the existing graph contents with the new cap set.
func Test1154_sync_from_caps(t *testing.T) {
	graph := NewLiveCapFab()

	caps := []*cap.Cap{
		makeTestCapForGraph("media:document;ext=pdf", "media:digitized", "op1", "Op1"),
		makeTestCapForGraph("media:digitized", "media:summary-text", "op2", "Op2"),
	}
	graph.SyncFromCaps(caps, allBookends(t, caps...))

	nodeCount, edgeCount := graph.Stats()
	assert.Equal(t, 2, edgeCount)
	assert.Equal(t, 3, nodeCount)

	// Sync again with different caps — should replace
	newCaps := []*cap.Cap{
		makeTestCapForGraph("media:image", "media:digitized", "ocr", "OCR"),
	}
	graph.SyncFromCaps(newCaps, allBookends(t, newCaps...))

	nodeCount, edgeCount = graph.Stats()
	assert.Equal(t, 1, edgeCount)
	assert.Equal(t, 2, nodeCount)
}

// TEST791: Tests sync_from_cap_urns actually adds edges
func Test791_sync_from_cap_urns_adds_edges(t *testing.T) {
	registry := fabric.NewForTest()

	disbind := makeTestCapForGraph("media:document;ext=pdf", "media:enc=utf8;page", "disbind", "Disbind PDF")
	choose := makeTestCapForGraph("media:enc=utf8", "media:decision;enc=utf8;fmt=json;record", "choose", "Make a Decision")
	registry.AddCapsToCache([]*cap.Cap{disbind, choose})

	// Cap URN strings as cartridges would report them.
	capUrns := []string{disbind.Urn.String(), choose.Urn.String()}

	graph := NewLiveCapFab()
	require.NoError(t, graph.SyncFromCapUrns(capUrns, registry))

	// Should have exactly 2 Cap edges (no pre-computed cardinality edges).
	_, edgeCount := graph.Stats()
	assert.Equal(t, 2, edgeCount, "Should have exactly 2 Cap edges, got %d", edgeCount)
}

// splitCaps: `split` takes text; its main output `head`, another output
// `rest`, a sequence output `parts`, and an output `same` that carries the
// input unchanged. And `count`, which takes `rest`.
func splitCaps() (*cap.Cap, *cap.Cap) {
	split := makeTestCapForGraph("media:enc=utf8;ext=txt;text=prose", "media:enc=utf8;head", "split", "Split")
	split.AddOutput(*cap.NewCapOutput("media:enc=utf8;head", "head", "the head"))
	split.AddOutput(*cap.NewCapOutput("media:enc=utf8;rest", "rest", "the rest"))
	parts := cap.NewCapOutput("media:enc=utf8;part", "parts", "the parts")
	parts.IsSequence = true
	split.AddOutput(*parts)
	split.AddOutput(*cap.NewCapOutput("media:enc=utf8;same", "same", "the input").CarryingInput())
	count := makeTestCapForGraph("media:enc=utf8;rest", "media:integer;numeric", "count", "Count")
	count.AddOutput(*cap.NewCapOutput("media:integer;numeric", "output", "Count"))
	return split, count
}

// TEST12847: every output of a cap other than its main one is reachable by
// planning: the search has an edge from the cap's input to that output's own
// type, and a strand that reaches it records which output it took (by URN),
// with that output's cardinality. An output that carries the input has no
// type of its own and no edge; the main output's edge is the cap's.
func Test12847_a_caps_other_outputs_are_reachable_by_planning(t *testing.T) {
	split, count := splitCaps()
	graph := NewLiveCapFab()
	graph.AddCap(split)
	graph.AddCap(count)
	graph.SetBookends(allBookends(t, split, count))
	_, edgeCount := graph.Stats()
	assert.Equal(t, 4, edgeCount, "split: head, rest, parts; count: one")

	media := func(s string) *urn.MediaUrn {
		u, err := urn.NewMediaUrnFromString(s)
		require.NoError(t, err)
		return u
	}
	text := media("media:enc=utf8;ext=txt;text=prose")
	onlyStep := func(target string) *StrandStep {
		paths := admitted(graph.FindPathsToExactTarget(text, media(target), false, 3, 10))
		require.Len(t, paths, 1, "one path to %s", target)
		require.Len(t, paths[0].Steps, 1)
		return paths[0].Steps[0]
	}

	assert.Nil(t, onlyStep("media:enc=utf8;head").OutputUrn)

	rest := onlyStep("media:enc=utf8;rest")
	assert.True(t, rest.CapUrnVal.IsEquivalent(split.Urn))
	require.NotNil(t, rest.OutputUrn)
	assert.Equal(t, "media:enc=utf8;rest", rest.OutputUrn.String())
	assert.False(t, rest.OutputIsSequence)
	assert.Equal(t, "media:enc=utf8;rest", rest.ToSpec.String(), "the output's own type, not the effect's")

	assert.True(t, onlyStep("media:enc=utf8;part").OutputIsSequence, "the output's own cardinality")

	assert.Empty(t, admitted(graph.FindPathsToExactTarget(text, media("media:enc=utf8;same"), false, 3, 10)),
		"a carried output is reached by no edge")

	// Through another output and on: count is fed by split, by token.
	paths := admitted(graph.FindPathsToExactTarget(text, media("media:integer;numeric"), false, 3, 10))
	require.Len(t, paths, 1)
	steps := paths[0].Steps
	require.Len(t, steps, 2)
	assert.NotNil(t, steps[0].OutputUrn)
	assert.Nil(t, steps[1].OutputUrn)
	require.Len(t, steps[1].Inputs, 1)
	assert.Equal(t, NewArgSourceStep(steps[0].TokenId), steps[1].Inputs[0].Source)
	assert.False(t, steps[0].TokenId.IsZero())
}

// TEST12877: a sink is never a step of a path. A discard takes anything and
// produces nothing; with it in the graph, text reached `media:void`, which
// conforms to `media:`, and went on into a cap that takes anything — a path to
// the target through a value that never exists.
func Test12877_a_sink_is_never_a_step_of_a_path(t *testing.T) {
	discard := makeTestCapForGraph("media:", "media:void", "discard", "Discard")
	render := makeTestCapForGraph("media:enc=utf8;ext=txt;text=prose", "media:ext=png;image", "render", "Render")
	thumbnail := makeTestCapForGraph("media:", "media:ext=png;image", "thumbnail", "Thumbnail")
	graph := NewLiveCapFab()
	graph.AddCap(discard)
	graph.AddCap(render)
	graph.AddCap(thumbnail)
	graph.SetBookends(allBookends(t, render, thumbnail))
	_, edgeCount := graph.Stats()
	assert.Equal(t, 2, edgeCount, "the sink adds no edge")

	text, err := urn.NewMediaUrnFromString("media:enc=utf8;ext=txt;text=prose")
	require.NoError(t, err)
	png, err := urn.NewMediaUrnFromString("media:ext=png;image")
	require.NoError(t, err)
	paths := admitted(graph.FindPathsToExactTarget(text, png, false, 4, 50))
	var titles [][]string
	for _, path := range paths {
		var steps []string
		for _, step := range path.Steps {
			steps = append(steps, step.Title())
		}
		titles = append(titles, steps)
	}
	// Render, thumbnail on the text itself, and a thumbnail of what was rendered.
	require.Equal(t, [][]string{{"Render"}, {"Thumbnail"}, {"Render", "Thumbnail"}}, titles)
	for _, path := range paths {
		for _, step := range path.Steps {
			assert.False(t, step.ToSpec.IsVoid(), "a step to media:void: %v", titles)
		}
	}
}

const (
	pagedUrn     = "media:document;ext=pdf"
	proseUrn     = "media:enc=utf8;text=prose"
	proseFileUrn = "media:enc=utf8;ext=txt;text=prose"
)

// pagedGraph takes a document apart into pages of prose, joins prose, merges
// documents, sums prose up, and writes prose from a prompt, which says so when
// marked.
func pagedGraph(t *testing.T, marked bool) *LiveCapFab {
	takePages := makeTestCapForGraph(pagedUrn, proseFileUrn, "take-pages", "Pages")
	pages := cap.NewCapOutput(takePages.Urn.OutSpec(), "output", "o")
	pages.IsSequence = true
	takePages.Outputs = []cap.CapOutput{*pages}
	join := makeTestCapForGraph(proseUrn, proseFileUrn, "join", "Join")
	join.Args[0].IsSequence = true
	merge := makeTestCapForGraph(pagedUrn, pagedUrn, "merge", "Merge")
	merge.Args[0].IsSequence = true
	write := makeTestCapForGraph(proseUrn, proseFileUrn, "write", "Write")
	if marked {
		write.Metadata = map[string]string{"main_input": "instruction"}
	}
	graph := NewLiveCapFab()
	for _, c := range []*cap.Cap{takePages, join, merge, makeTestCapForGraph(proseUrn, proseFileUrn, "sum-up", "Sum Up"), write} {
		graph.AddCap(c)
	}
	var files []*urn.MediaUrn
	for _, file := range []string{pagedUrn, proseFileUrn} {
		media, err := urn.NewMediaUrnFromString(file)
		require.NoError(t, err)
		files = append(files, media)
	}
	graph.SetBookends(files)
	return graph
}

// routesToProse names the steps of each route from source to a prose file, in
// their order.
func routesToProse(t *testing.T, graph *LiveCapFab, source string, isSequence bool) []string {
	from, err := urn.NewMediaUrnFromString(source)
	require.NoError(t, err)
	prose, err := urn.NewMediaUrnFromString(proseFileUrn)
	require.NoError(t, err)
	found := []string{}
	for _, route := range admitted(graph.FindPathsToExactTarget(from, prose, isSequence, 6, 50)) {
		var steps []string
		for _, step := range route.Steps {
			if step.IsCap() {
				steps = append(steps, step.Title())
			} else {
				steps = append(steps, "ForEach")
			}
		}
		found = append(found, strings.Join(steps, " > "))
	}
	return found
}

// TEST7497: One result for the whole of what was given comes before one for each
// part: a document's text, then the text of each page, then the summary of the
// document, then a summary of each page. Several documents are each taken whole
func Test7497_the_whole_comes_before_its_parts(t *testing.T) {
	graph := pagedGraph(t, true)
	assert.Equal(t,
		[]string{"Pages > Join", "Pages", "Pages > Join > Sum Up", "Pages > ForEach > Sum Up"},
		routesToProse(t, graph, pagedUrn, false))
	each := routesToProse(t, graph, pagedUrn, true)
	require.GreaterOrEqual(t, len(each), 2)
	assert.Equal(t, []string{"ForEach > Pages > Join", "ForEach > Pages"}, each[:2])
}

// TEST7498: A route may end with one step that keeps the type and count in hand,
// making something else of the same form: a text's summary is a text. Nothing
// follows it, and no route uses a cap twice
func Test7498_a_last_step_may_keep_the_type_in_hand(t *testing.T) {
	graph := pagedGraph(t, true)
	assert.Equal(t, []string{"Sum Up"}, routesToProse(t, graph, proseFileUrn, false))
	for _, route := range routesToProse(t, graph, pagedUrn, true) {
		assert.LessOrEqual(t, strings.Count(route, "Join"), 1, route)
		assert.LessOrEqual(t, strings.Count(route, "Sum Up"), 1, route)
		assert.NotContains(t, route, "Sum Up >")
	}
}

// TEST7499: A cap that takes several values and gives one inside what it takes is
// no step where there is one value alone, in the routes to a target and in what a
// source can become; the parts a step made of it are joined, and so are the values
// given together
func Test7499_one_value_is_not_joined(t *testing.T) {
	const tableUrn = "media:enc=utf8;ext=csv;fmt=csv"
	join := makeTestCapForGraph("media:enc=utf8", proseFileUrn, "join-any", "Join Any")
	join.Args[0].IsSequence = true
	table, err := urn.NewMediaUrnFromString(tableUrn)
	require.NoError(t, err)
	prose, err := urn.NewMediaUrnFromString(proseFileUrn)
	require.NoError(t, err)
	graph := NewLiveCapFab()
	graph.AddCap(join)
	graph.SetBookends([]*urn.MediaUrn{table, prose})
	assert.Empty(t, routesToProse(t, graph, tableUrn, false))
	assert.Equal(t, []string{"Join Any"}, routesToProse(t, graph, tableUrn, true))
	alone, refused := graph.GetReachableTargets(table, false, 4)
	require.Nil(t, refused)
	assert.Empty(t, alone)
	several, refused := graph.GetReachableTargets(table, true, 4)
	require.Nil(t, refused)
	assert.Len(t, several, 1)
	assert.Equal(t, "Pages > Join", routesToProse(t, pagedGraph(t, true), pagedUrn, false)[0])
}

// TEST7500: A cap whose definition says that its main input is an instruction is
// in no route the planner finds; one that says nothing is
func Test7500_a_cap_given_an_instruction_is_no_step_of_the_planner(t *testing.T) {
	assert.NotContains(t, routesToProse(t, pagedGraph(t, true), proseFileUrn, false), "Write")
	assert.Contains(t, routesToProse(t, pagedGraph(t, false), proseFileUrn, false), "Write")
}
