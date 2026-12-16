package standard_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The standard caps are written by hand in this package, which cannot import
// urn (urn imports it); these tests read what it writes the way every reader
// does, through the cap URN parser.

func parsedCapUrn(t *testing.T, s string) *urn.CapUrn {
	t.Helper()
	parsed, err := urn.NewCapUrnFromString(s)
	require.NoError(t, err, "%s parses", s)
	return parsed
}

// TEST307: Test model_availability_urn builds valid cap URN with correct op and media defs
func Test307_model_availability_urn(t *testing.T) {
	parsed := parsedCapUrn(t, standard.ModelAvailabilityUrn())
	assert.True(t, parsed.HasMarkerTag("model-availability"), "URN must have model-availability marker")
	assert.Equal(t, standard.MediaModelSpec, parsed.InSpec(), "input must be model-spec")
	assert.Equal(t, standard.MediaAvailabilityOutput, parsed.OutSpec(), "output must be availability output")
}

// TEST308: Test model_path_urn builds valid cap URN with correct op and media defs
func Test308_model_path_urn(t *testing.T) {
	parsed := parsedCapUrn(t, standard.ModelPathUrn())
	assert.True(t, parsed.HasMarkerTag("model-path"), "URN must have model-path marker")
	assert.Equal(t, standard.MediaModelSpec, parsed.InSpec(), "input must be model-spec")
	assert.Equal(t, standard.MediaPathOutput, parsed.OutSpec(), "output must be path output")
}

// standardCapsWritten is every standard cap URN this library writes, each by
// a name that says which builder wrote it: the constants, the builders, the
// language-tagged ones for English, every coercion and every format conversion.
func standardCapsWritten(t *testing.T) map[string]string {
	t.Helper()
	written := map[string]string{
		"identity":                standard.CapIdentity,
		"discard":                 standard.CapDiscard,
		"adapter_selection":       standard.CapAdapterSelection,
		"lookup_cap_fabric":       standard.CapLookupCapFabric,
		"lookup_media_def_fabric": standard.CapLookupMediaDefFabric,
		"llm_generate_text":       standard.LlmGenerateTextUrn(),
		"model_availability":      standard.ModelAvailabilityUrn(),
		"model_path":              standard.ModelPathUrn(),
	}
	add := func(name, s string) {
		_, taken := written[name]
		require.False(t, taken, "two standard caps are named %s", name)
		written[name] = s
	}
	for _, builder := range []struct {
		name  string
		build func(string) string
	}{
		{"same", standard.SameUrn},
		{"classify", standard.ClassifyUrn},
		{"score", standard.ScoreUrn},
		{"verify", standard.VerifyUrn},
		{"route", standard.RouteUrn},
		{"normalize", standard.NormalizeUrn},
		{"extract", standard.ExtractUrn},
		{"ask", standard.AskUrn},
		{"explain", standard.ExplainUrn},
		{"summarize", standard.SummarizeUrn},
	} {
		add(builder.name+":en", builder.build("en"))
	}
	for _, path := range standard.AllCoercionPaths() {
		add("coercion:"+path[0]+":"+path[1], standard.CoercionUrn(path[0], path[1]))
	}
	for _, path := range standard.AllFormatConversionPaths() {
		add("format_conversion:"+path.Title, standard.FormatConversionUrn(path))
	}
	return written
}

// TEST7460: every capdag library reads the standard cap URNs capdag-go
// writes: each one its fixture holds parses as a cap URN; and the URNs this
// library writes are the ones its fixture holds, byte for byte
func Test7460_every_library_reads_the_standard_cap_urns_go_writes(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("testdata", "standard_caps", "go.json"))
	require.NoError(t, err)

	var held map[string]string
	require.NoError(t, json.Unmarshal(fixture, &held))
	for name, s := range held {
		_, err := urn.NewCapUrnFromString(s)
		assert.NoError(t, err, "the standard cap %s parses: %s", name, s)
	}

	var writes bytes.Buffer
	encoder := json.NewEncoder(&writes)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	require.NoError(t, encoder.Encode(standardCapsWritten(t)))
	assert.Equal(t, string(fixture), writes.String(), "the Go library writes the standard caps its fixture holds")
}
