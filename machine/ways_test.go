package machine

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/machinefabric/capdag-go/cap"
)

const (
	waysPdf     = "media:document;ext=pdf"
	waysText    = "media:enc=utf8;ext=txt;text=prose"
	waysProse   = "media:enc=utf8;text=prose"
	waysPng     = "media:ext=png;image"
	waysRecords = "media:enc=utf8;fmt=csv;list;record"
	waysPlain   = "media:enc=utf8"
	waysYaml    = "media:enc=utf8;ext=yaml;fmt=yaml"
)

// waysCaps are the capabilities of the tests' fabric, by their titles.
func waysCaps() map[string]*cap.Cap {
	made := map[string]*cap.Cap{}
	for _, c := range []struct {
		from, name, to             string
		takesSeveral, givesSeveral bool
	}{
		{waysPdf, "extract", waysText, false, true},
		{waysProse, "join", waysText, true, false},
		{waysProse, "summarize", waysText, false, false},
		{waysPdf, "pictures", waysPng, false, true},
		{waysPng, "read", waysText, false, false},
		{waysRecords, "convert", waysYaml, false, false},
		{waysPlain, "wrap", waysYaml, false, false},
		{waysRecords, "merge", waysYaml, true, false},
	} {
		in, out := stdinArg(c.from, "input"), outputOf(c.to, "output", c.name)
		in.IsSequence, out.IsSequence = c.takesSeveral, c.givesSeveral
		made[c.name] = definition(fmt.Sprintf(`cap:in="%s";%s;out="%s"`, c.from, c.name, c.to), c.name,
			[]cap.CapArg{in}, []cap.CapOutput{out})
	}
	return made
}

// waysOf adds a machine for each chain of steps, one after another.
func waysOf(t *testing.T, many bool, chains ...[]string) *Ways {
	t.Helper()
	caps := waysCaps()
	var held []*cap.Cap
	for _, c := range caps {
		held = append(held, c)
	}
	registry := registryWith(held)
	ways := NewWays(registry, many)
	for _, steps := range chains {
		var notation strings.Builder
		for at, step := range steps {
			fmt.Fprintf(&notation, "[s%d %s]", at, caps[step].Urn)
		}
		for at := range steps {
			fmt.Fprintf(&notation, "[n%d -> s%d -> n%d]", at, at, at+1)
		}
		if _, err := ways.Add(notation.String()); err != nil {
			t.Fatal(err)
		}
	}
	return ways
}

func wantPlaces(t *testing.T, what string, got, want []int) {
	t.Helper()
	if len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
		t.Errorf("%s: got %v, want %v", what, got, want)
	}
}

// TEST2360: of the ways from a PDF to a text, the whole text comes first, then
// the text of each page, then the summary of the whole; the summary of each
// page and what takes more work are less direct, and nothing found is lost. One
// that cannot run here is offered nowhere.
func Test2360_the_whole_text_of_a_pdf_is_offered_first(t *testing.T) {
	ways := waysOf(t, false,
		[]string{"extract", "join"},
		[]string{"extract"},
		[]string{"extract", "join", "summarize"},
		[]string{"extract", "summarize"},
		[]string{"pictures", "read", "join"},
		[]string{"pictures", "read"},
	)
	placed := ways.Arrange([]bool{true, true, true, true, true, true})
	wantPlaces(t, "first", placed.First, []int{0, 1, 2})
	wantPlaces(t, "offered", placed.Offered(), []int{0, 1, 2, 3, 4, 5})
	wantPlaces(t, "left out", placed.LeftOut, nil)
	if placed.Taken != nil {
		t.Errorf("several ways are never settled on, got %d", *placed.Taken)
	}

	placed = ways.Arrange([]bool{false, true, true, true, true, true})
	wantPlaces(t, "left out", placed.LeftOut, []int{0})
	for _, k := range placed.Offered() {
		if k == 0 {
			t.Error("a way that cannot run here is offered")
		}
	}
}

// TEST2361: one CSV is read as a CSV before it is read as plain text, and
// converted before it is merged with nothing; several CSVs are merged and
// converted alike. A plain reading is offered first only where no closer one
// can run here.
func Test2361_one_file_is_read_closely_and_merged_with_nothing_last(t *testing.T) {
	chains := [][]string{{"merge"}, {"wrap"}, {"convert"}}
	one := waysOf(t, false, chains...)
	placed := one.Arrange([]bool{true, true, true})
	wantPlaces(t, "one, first", placed.First, []int{2})
	wantPlaces(t, "one, more", placed.More, []int{0, 1})
	placed = waysOf(t, true, chains...).Arrange([]bool{true, true, true})
	wantPlaces(t, "three, first", placed.First, []int{0, 2})
	wantPlaces(t, "three, more", placed.More, []int{1})
	placed = one.Arrange([]bool{false, true, false})
	wantPlaces(t, "only text, first", placed.First, []int{1})
	if placed.Taken == nil || *placed.Taken != 1 {
		t.Errorf("the only way that can run here is settled on, got %v", placed.Taken)
	}
}

// TEST2362: what a way gives of several files is said of its results: one for
// each file, several for each, or one of all of them.
func Test2362_what_a_way_gives_of_several_files(t *testing.T) {
	ways := waysOf(t, true, []string{"extract", "join"}, []string{"extract"}, []string{"extract", "join", "join"}, []string{"merge"})
	for place, want := range []WayResult{{true, 0, true}, {true, 1, false}, {false, 0, true}, {false, 0, false}} {
		got := ways.Results(place)
		if len(got) != 1 || got[0] != want {
			t.Errorf("way %d gives %v, want %v", place, got, want)
		}
	}
}
