package cap

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/machinefabric/capdag-go/media"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
	taggedurn "github.com/machinefabric/tagged-urn-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Test helper to create URNs with required in/out specs
func capTestUrn(tags string) string {
	if tags == "" {
		return `cap:in="media:void";out="media:enc=utf8;fmt=json;record"`
	}
	return `cap:in="media:void";out="media:enc=utf8;fmt=json;record";` + tags
}

// TEST108: Test creating new cap with URN, title, and command verifies correct initialization
func Test108_cap_creation(t *testing.T) {
	id, err := urn.NewCapUrnFromString(capTestUrn("transform;format=json;data-processing"))
	require.NoError(t, err)

	cap := NewCap(id, "Transform JSON Data", []string{"test-command"})

	// Check that URN string contains the expected tags
	urnStr := cap.UrnString()
	assert.Contains(t, urnStr, "transform")
	assert.Contains(t, urnStr, "in=")
	assert.Contains(t, urnStr, "media:void")
	assert.Contains(t, urnStr, "out=")
	assert.Contains(t, urnStr, "record")
	assert.Equal(t, "Transform JSON Data", cap.Title)
	assert.NotNil(t, cap.Metadata)
	assert.Empty(t, cap.Metadata)
}

// TEST109: Test creating cap with metadata initializes and retrieves metadata correctly
func Test109_cap_with_metadata(t *testing.T) {
	id, err := urn.NewCapUrnFromString(capTestUrn("arithmetic;compute;subtype=math"))
	require.NoError(t, err)

	metadata := map[string]string{
		"precision":  "double",
		"operations": "add,subtract,multiply,divide",
	}

	cap := NewCapWithMetadata(id, "Perform Mathematical Operations", []string{"test-command"}, metadata)

	assert.Equal(t, "Perform Mathematical Operations", cap.Title)

	precision, exists := cap.GetMetadata("precision")
	assert.True(t, exists)
	assert.Equal(t, "double", precision)

	operations, exists := cap.GetMetadata("operations")
	assert.True(t, exists)
	assert.Equal(t, "add,subtract,multiply,divide", operations)

	assert.True(t, cap.HasMetadata("precision"))
	assert.False(t, cap.HasMetadata("nonexistent"))
}

// TEST110: Test cap matching with subset semantics for request fulfillment
func Test110_cap_matching(t *testing.T) {
	// Use type=data-processing key-value instead of flag for proper matching
	id, err := urn.NewCapUrnFromString(capTestUrn("transform;format=json;type=data-processing"))
	require.NoError(t, err)

	cap := NewCap(id, "Transform JSON Data", []string{"test-command"})

	assert.True(t, cap.MatchesRequest(capTestUrn("transform;format=json;type=data-processing")))
	assert.True(t, cap.MatchesRequest(capTestUrn("transform;format=*;type=data-processing")))
	assert.True(t, cap.MatchesRequest(capTestUrn("type=data-processing")))
	assert.False(t, cap.MatchesRequest(capTestUrn("type=compute")))
}

// TEST111: Test getting and setting cap title updates correctly
func Test111_cap_title(t *testing.T) {
	id, err := urn.NewCapUrnFromString(capTestUrn("extract;target=metadata"))
	require.NoError(t, err)

	cap := NewCap(id, "Extract Document Metadata", []string{"extract-metadata"})

	assert.Equal(t, "Extract Document Metadata", cap.GetTitle())
	assert.Equal(t, "Extract Document Metadata", cap.Title)

	cap.SetTitle("Extract File Metadata")
	assert.Equal(t, "Extract File Metadata", cap.GetTitle())
	assert.Equal(t, "Extract File Metadata", cap.Title)
}

// TEST112: Test cap equality based on URN and title matching
func Test112_cap_definition_equality(t *testing.T) {
	id1, err := urn.NewCapUrnFromString(capTestUrn("transform;format=json"))
	require.NoError(t, err)
	id2, err := urn.NewCapUrnFromString(capTestUrn("transform;format=json"))
	require.NoError(t, err)

	cap1 := NewCap(id1, "Transform JSON Data", []string{"transform"})
	cap2 := NewCap(id2, "Transform JSON Data", []string{"transform"})
	cap3 := NewCap(id2, "Convert JSON Format", []string{"transform"})

	assert.True(t, cap1.Equals(cap2))
	assert.False(t, cap1.Equals(cap3))
	assert.False(t, cap2.Equals(cap3))
}

// TEST113: Test cap stdin support via args with stdin source and serialization roundtrip
func Test113_cap_stdin(t *testing.T) {
	id, err := urn.NewCapUrnFromString(capTestUrn("generate;target=embeddings"))
	require.NoError(t, err)

	cap := NewCap(id, "Generate Embeddings", []string{"generate"})

	// By default, caps should not accept stdin
	assert.False(t, cap.AcceptsStdin())
	assert.Nil(t, cap.GetStdinMediaUrn())

	// Enable stdin support by adding an arg with a stdin source
	stdinUrn := "media:enc=utf8"
	inputTextDesc := "Input text"
	stdinArg := CapArg{
		MediaUrn:       "media:enc=utf8",
		Required:       true,
		Sources:        []ArgSource{{Stdin: &stdinUrn}},
		ArgDescription: &inputTextDesc,
	}
	cap.AddArg(stdinArg)

	assert.True(t, cap.AcceptsStdin())
	assert.Equal(t, "media:enc=utf8", *cap.GetStdinMediaUrn())

	// Test serialization/deserialization preserves the args
	serialized, err := json.Marshal(cap)
	require.NoError(t, err)
	assert.Contains(t, string(serialized), `"args"`)
	assert.Contains(t, string(serialized), `"stdin"`)

	var deserialized Cap
	err = json.Unmarshal(serialized, &deserialized)
	require.NoError(t, err)
	assert.True(t, deserialized.AcceptsStdin())
	assert.Equal(t, "media:enc=utf8", *deserialized.GetStdinMediaUrn())
}

// TEST114: Test ArgSource type variants stdin, position, and cli_flag with their accessors
func Test114_arg_source_types(t *testing.T) {
	// Test stdin source
	stdinUrn := "media:text"
	stdinSource := ArgSource{Stdin: &stdinUrn}
	assert.Equal(t, "stdin", stdinSource.GetType())
	assert.NotNil(t, stdinSource.StdinMediaUrn())
	assert.Equal(t, "media:text", *stdinSource.StdinMediaUrn())
	assert.Nil(t, stdinSource.GetPosition())
	assert.Nil(t, stdinSource.GetCliFlag())

	// Test position source
	pos := 0
	positionSource := ArgSource{Position: &pos}
	assert.Equal(t, "position", positionSource.GetType())
	assert.Nil(t, positionSource.StdinMediaUrn())
	assert.NotNil(t, positionSource.GetPosition())
	assert.Equal(t, 0, *positionSource.GetPosition())
	assert.Nil(t, positionSource.GetCliFlag())

	// Test cli_flag source
	flag := "--input"
	cliFlagSource := ArgSource{CliFlag: &flag}
	assert.Equal(t, "cli_flag", cliFlagSource.GetType())
	assert.Nil(t, cliFlagSource.StdinMediaUrn())
	assert.Nil(t, cliFlagSource.GetPosition())
	assert.NotNil(t, cliFlagSource.GetCliFlag())
	assert.Equal(t, "--input", *cliFlagSource.GetCliFlag())
}

// TEST115: Test CapArg serialization and deserialization with multiple sources
func Test115_cap_arg_serialization(t *testing.T) {
	flag := "--name"
	pos := 0
	desc := "The name argument"
	metadata := map[string]any{
		"kind":  "example",
		"flags": []any{true, false},
	}
	arg := CapArg{
		MediaUrn:       "media:string",
		Required:       true,
		Sources:        []ArgSource{{CliFlag: &flag}, {Position: &pos}},
		ArgDescription: &desc,
		DefaultValue:   400,
		Metadata:       metadata,
	}

	serialized, err := json.Marshal(arg)
	require.NoError(t, err)
	jsonStr := string(serialized)

	assert.Contains(t, jsonStr, `"media_urn":"media:string"`)
	assert.Contains(t, jsonStr, `"required":true`)
	assert.Contains(t, jsonStr, `"cli_flag":"--name"`)
	assert.Contains(t, jsonStr, `"position":0`)
	assert.Contains(t, jsonStr, `"default_value":400`)

	var deserialized CapArg
	err = json.Unmarshal(serialized, &deserialized)
	require.NoError(t, err)
	assert.Equal(t, arg.MediaUrn, deserialized.MediaUrn)
	assert.Equal(t, arg.Required, deserialized.Required)
	require.NotNil(t, deserialized.ArgDescription)
	assert.Equal(t, *arg.ArgDescription, *deserialized.ArgDescription)
	assert.Equal(t, json.Number("400"), deserialized.DefaultValue)
	assert.Equal(t, map[string]any{
		"kind":  "example",
		"flags": []any{true, false},
	}, deserialized.Metadata)
}

// TEST116: Test CapArg constructor methods basic and with_description create args correctly
func Test116_cap_arg_constructors(t *testing.T) {
	// Test basic constructor
	flag := "--name"
	arg := NewCapArg("media:string", "arg", true, []ArgSource{{CliFlag: &flag}})
	assert.Equal(t, "media:string", arg.MediaUrn)
	assert.True(t, arg.Required)
	assert.Len(t, arg.Sources, 1)
	assert.Nil(t, arg.ArgDescription)
	assert.Nil(t, arg.DefaultValue)

	// Test with description
	pos := 0
	arg2 := NewCapArgWithDescription(
		"media:integer", "position",
		false,
		[]ArgSource{{Position: &pos}},
		"The count argument",
	)
	assert.Equal(t, "media:integer", arg2.MediaUrn)
	assert.False(t, arg2.Required)
	require.NotNil(t, arg2.ArgDescription)
	assert.Equal(t, "The count argument", *arg2.ArgDescription)
}

// Helper matching Rust's test_urn (with in="media:void";out="media:record")
func defTestUrn(tags string) string {
	if tags == "" {
		return `cap:in="media:void";out="media:record"`
	}
	return `cap:in="media:void";out="media:record";` + tags
}

// TEST591: is_more_specific_than returns true when self has more tags for same request
func Test591_is_more_specific_than(t *testing.T) {
	generalUrn, err := urn.NewCapUrnFromString(defTestUrn("transform"))
	require.NoError(t, err)
	general := NewCap(generalUrn, "General", []string{"cmd"})

	specificUrn, err := urn.NewCapUrnFromString(defTestUrn("transform;format=json"))
	require.NoError(t, err)
	specific := NewCap(specificUrn, "Specific", []string{"cmd"})

	unrelatedUrn, err := urn.NewCapUrnFromString(defTestUrn("convert"))
	require.NoError(t, err)
	unrelated := NewCap(unrelatedUrn, "Unrelated", []string{"cmd"})

	// Specific is more specific than general for the general request
	assert.True(t, specific.IsMoreSpecificThan(general, defTestUrn("transform")),
		"specific cap must be more specific than general")
	assert.False(t, general.IsMoreSpecificThan(specific, defTestUrn("transform")),
		"general cap must not be more specific than specific")

	// If either doesn't accept the request, returns false
	assert.False(t, general.IsMoreSpecificThan(unrelated, defTestUrn("transform")),
		"unrelated cap doesn't accept request, so no comparison possible")
}

// TEST592: remove_metadata adds then removes metadata correctly
func Test592_remove_metadata(t *testing.T) {
	u, err := urn.NewCapUrnFromString(defTestUrn("test"))
	require.NoError(t, err)
	c := NewCap(u, "Test", []string{"cmd"})

	c.SetMetadata("key1", "val1")
	c.SetMetadata("key2", "val2")
	assert.True(t, c.HasMetadata("key1"))
	assert.True(t, c.HasMetadata("key2"))

	removed, ok := c.RemoveMetadata("key1")
	assert.True(t, ok)
	assert.Equal(t, "val1", removed)
	assert.False(t, c.HasMetadata("key1"))
	assert.True(t, c.HasMetadata("key2"))

	// Removing non-existent returns false
	_, ok = c.RemoveMetadata("nonexistent")
	assert.False(t, ok)
}

// TEST593: registered_by lifecycle — set, get, clear
func Test593_registered_by_lifecycle(t *testing.T) {
	u, err := urn.NewCapUrnFromString(defTestUrn("test"))
	require.NoError(t, err)
	c := NewCap(u, "Test", []string{"cmd"})

	// Initially nil
	assert.Nil(t, c.GetRegisteredBy())

	// Set
	reg := NewRegisteredBy("alice", "2026-02-19T10:00:00Z")
	c.SetRegisteredBy(&reg)
	got := c.GetRegisteredBy()
	require.NotNil(t, got)
	assert.Equal(t, "alice", got.Username)
	assert.Equal(t, "2026-02-19T10:00:00Z", got.RegisteredAt)

	// Clear
	c.ClearRegisteredBy()
	assert.Nil(t, c.GetRegisteredBy())
}

// TEST594: metadata_json lifecycle — set, get, clear
func Test594_metadata_json_lifecycle(t *testing.T) {
	u, err := urn.NewCapUrnFromString(defTestUrn("test"))
	require.NoError(t, err)
	c := NewCap(u, "Test", []string{"cmd"})

	// Initially nil
	assert.Nil(t, c.GetMetadataJSON())

	// Set
	jsonData := map[string]any{"version": 2, "tags": []string{"experimental"}}
	c.SetMetadataJSON(jsonData)
	assert.Equal(t, jsonData, c.GetMetadataJSON())

	// Clear
	c.ClearMetadataJSON()
	assert.Nil(t, c.GetMetadataJSON())
}

// TEST595: with_args constructor stores args correctly
func Test595_with_args_constructor(t *testing.T) {
	u, err := urn.NewCapUrnFromString(defTestUrn("test"))
	require.NoError(t, err)
	pos := 0
	flag := "--count"
	args := []CapArg{
		NewCapArg("media:string", "position", true, []ArgSource{{Position: &pos}}),
		NewCapArg("media:integer", "arg", false, []ArgSource{{CliFlag: &flag}}),
	}

	c := NewCapWithArgs(u, "Test", []string{"cmd"}, args)
	assert.Len(t, c.GetArgs(), 2)
	assert.Equal(t, "media:string", c.GetArgs()[0].MediaUrn)
	assert.True(t, c.GetArgs()[0].Required)
	assert.Equal(t, "media:integer", c.GetArgs()[1].MediaUrn)
	assert.False(t, c.GetArgs()[1].Required)
}

// TEST596: with_full_definition constructor stores all fields
func Test596_with_full_definition_constructor(t *testing.T) {
	u, err := urn.NewCapUrnFromString(defTestUrn("test"))
	require.NoError(t, err)
	metadata := map[string]string{"env": "prod"}
	args := []CapArg{NewCapArg("media:string", "option", true, nil)}
	output := NewCapOutput("media:object", "output", "Output object")
	jsonMeta := map[string]any{"v": 1}
	desc := "Description"

	c := NewCapWithFullDefinition(
		u, "Full Cap", &desc, metadata, []string{"full-cmd"},
		args, []CapOutput{*output}, jsonMeta,
	)

	assert.Equal(t, "Full Cap", c.Title)
	require.NotNil(t, c.CapDescription)
	assert.Equal(t, "Description", *c.CapDescription)
	val, ok := c.GetMetadata("env")
	assert.True(t, ok)
	assert.Equal(t, "prod", val)
	assert.Equal(t, "full-cmd", c.PrimaryAlias())
	assert.Len(t, c.GetArgs(), 1)
	require.Len(t, c.GetOutputs(), 1)
	assert.Equal(t, "media:object", c.GetOutputs()[0].MediaUrn)
	// `media:object` is not this cap's `out=`, so it is an output and not
	// the main one: the constructor stores what it is given and decides
	// nothing (RULE21 is validation's).
	assert.Nil(t, c.MainOutput())
	assert.Equal(t, jsonMeta, c.GetMetadataJSON())
	// registered_by is not set by NewCapWithFullDefinition
	assert.Nil(t, c.GetRegisteredBy())
}

// TEST597: CapArg::with_full_definition stores all fields including optional ones
func Test597_cap_arg_with_full_definition(t *testing.T) {
	defaultVal := map[string]any{"chunk_size": 400, "timestamps": false}
	meta := map[string]any{"hint": "enter name"}
	flag := "--name"

	arg := NewCapArgWithFullDefinition(
		"media:string", "arg", true,
		[]ArgSource{{CliFlag: &flag}},
		"User name", defaultVal, meta,
	)

	assert.Equal(t, "media:string", arg.MediaUrn)
	assert.True(t, arg.Required)
	require.NotNil(t, arg.ArgDescription)
	assert.Equal(t, "User name", *arg.ArgDescription)
	assert.Equal(t, defaultVal, arg.DefaultValue)
	assert.Equal(t, meta, arg.GetMetadata())

	// Metadata lifecycle
	arg.ClearMetadata()
	assert.Nil(t, arg.GetMetadata())
	arg.SetMetadata("new")
	assert.Equal(t, "new", arg.GetMetadata())
}

// TEST598: CapOutput lifecycle — set_output, set/clear metadata
func Test598_cap_output_lifecycle(t *testing.T) {
	u, err := urn.NewCapUrnFromString(`cap:in="media:enc=utf8";regress;out="media:enc=utf8;fmt=json;record;regression"`)
	require.NoError(t, err)
	c := NewCap(u, "Test", []string{"cmd"})

	// Initially no outputs, so no main one.
	assert.Empty(t, c.GetOutputs())
	assert.Nil(t, c.MainOutput())

	// An output that is not the cap's `out=` is an output, and not the main one.
	residuals := NewCapOutput("media:enc=utf8;fmt=json;list;record;residual", "residuals", "Residuals")
	residuals.SetMetadata(map[string]any{"format": "plain"})
	c.AddOutput(*residuals)
	assert.Len(t, c.GetOutputs(), 1)
	assert.Nil(t, c.MainOutput(), "no output is the cap's out= yet")

	// The main output is found by URN equivalence with `out=`, wherever it
	// stands in the list and whatever order its tags are written in.
	c.AddOutput(*NewCapOutput("media:regression;record;fmt=json;enc=utf8", "fit", "The fit"))
	main := c.MainOutput()
	require.NotNil(t, main, "the output whose URN is out=")
	assert.Equal(t, "fit", main.GetName())

	// By the URN that identifies it, and by the name a machine uses.
	got := c.OutputByUrn("media:record;residual;list;fmt=json;enc=utf8")
	require.NotNil(t, got, "an output is identified by its media URN")
	assert.Equal(t, "residuals", got.GetName())
	assert.Equal(t, "Residuals", got.OutputDescription)
	assert.NotNil(t, got.GetMetadata())
	named := c.OutputNamed("residuals")
	require.NotNil(t, named)
	assert.Equal(t, "media:enc=utf8;fmt=json;list;record;residual", named.MediaUrn)
	assert.Nil(t, c.OutputNamed("fmt"), "a name is not read out of a URN")
	assert.Nil(t, c.OutputByUrn("media:enc=utf8"))

	// CapOutput with_full_definition
	output2 := NewCapOutputWithFullDefinition("media:enc=utf8;fmt=json", "output", "JSON output", map[string]any{"v": 2})
	assert.Equal(t, "media:enc=utf8;fmt=json", output2.MediaUrn)
	assert.NotNil(t, output2.GetMetadata())

	// Clear metadata on output
	output2.ClearMetadata()
	assert.Nil(t, output2.GetMetadata())
}

// Additional existing tests below (not part of TEST108-116 sequence)

func Test6238_CapRequestHandling(t *testing.T) {
	id, err := urn.NewCapUrnFromString(capTestUrn("extract;target=metadata"))
	require.NoError(t, err)

	cap1 := NewCap(id, "Extract Metadata", []string{"extract-cmd"})
	cap2 := NewCap(id, "Extract Metadata", []string{"extract-cmd"})

	assert.True(t, cap1.AcceptsRequest(cap2.Urn))

	otherId, err := urn.NewCapUrnFromString(capTestUrn("generate;image"))
	require.NoError(t, err)
	cap3 := NewCap(otherId, "Generate Image", []string{"generate-cmd"})

	assert.False(t, cap1.AcceptsRequest(cap3.Urn))
}

// TEST6245: Cap description
func Test6245_CapDescription(t *testing.T) {
	id, err := urn.NewCapUrnFromString(capTestUrn("parse;format=json;data"))
	require.NoError(t, err)

	cap1 := NewCapWithDescription(id, "Parse JSON Data", []string{"parse-cmd"}, "Parse JSON data")
	cap2 := NewCapWithDescription(id, "Parse JSON Data", []string{"parse-cmd"}, "Parse JSON data v2")
	cap3 := NewCapWithDescription(id, "Parse JSON Data", []string{"parse-cmd"}, "Parse JSON data")

	assert.False(t, cap1.Equals(cap2)) // Different descriptions
	assert.True(t, cap1.Equals(cap3))  // Same everything
}

// TEST6248: Cap with media defs
func Test6248_CapWithMediaDefs(t *testing.T) {
	// Use proper in/out in the URN - custom media URN in out
	id, err := urn.NewCapUrnFromString(`cap:in="media:string";query;out="media:result";target=structured`)
	require.NoError(t, err)

	cap := NewCap(id, "Query Structured Data", []string{"query-cmd"})

	// Get test registry and seed the specs the cap references.
	registry := testRegistry(t)
	if err := registry.AddSpec((media.NewMediaDef(standard.MediaString, "text/plain", media.ProfileStr)).ToStored()); err != nil {
		panic(err)
	}
	if err := registry.AddSpec((media.NewMediaDefWithSchema(
		"media:result",
		"application/json",
		"https://example.com/schema/result",
		map[string]any{
			"type": "object",
			"properties": map[string]any{
				"data": map[string]any{"type": "string"},
			},
		},
	)).ToStored()); err != nil {
		panic(err)
	}

	// Add an argument using the media URN with new architecture
	cliFlag := "--query"
	pos := 0
	queryDesc := "The query string"
	cap.AddArg(CapArg{
		MediaUrn:       standard.MediaString,
		Required:       true,
		Sources:        []ArgSource{{CliFlag: &cliFlag}, {Position: &pos}},
		ArgDescription: &queryDesc,
	})

	// Add output
	cap.AddOutput(*NewCapOutput("media:result", "output", "Query result"))

	// Resolve the argument spec
	args := cap.GetArgs()
	require.Len(t, args, 1)
	arg := args[0]
	resolved := oneDefinition(t)(arg.Resolve(registry))
	assert.Equal(t, "text/plain", resolved.MediaType)
	assert.Equal(t, media.ProfileStr, resolved.ProfileURI)

	// Resolve the output spec
	outResolved := oneDefinition(t)(cap.MainOutput().Resolve(registry))
	assert.Equal(t, "application/json", outResolved.MediaType)
	assert.NotNil(t, outResolved.Schema)
}

// TEST1127: Documentation field round-trips through JSON serialize/deserialize.
// The body must survive multi-line markdown with CRLF, backticks, double quotes,
// and Unicode characters — every character must be preserved.
func Test1127_cap_documentation_round_trip_with_markdown_body(t *testing.T) {
	u, err := urn.NewCapUrnFromString(defTestUrn("documented"))
	require.NoError(t, err)
	c := NewCap(u, "Documented Cap", []string{"documented"})

	body := "# Documented Cap\r\n\nDoes the thing.\n\n```bash\necho \"hi\"\n```\n\nSee also: ★\n"
	c.SetDocumentation(body)
	require.Equal(t, body, *c.GetDocumentation())

	data, err := json.Marshal(c)
	require.NoError(t, err)
	require.Contains(t, string(data), `"documentation"`,
		"documentation field must be present in JSON output")

	var restored Cap
	require.NoError(t, json.Unmarshal(data, &restored))
	require.NotNil(t, restored.GetDocumentation(), "documentation must survive round-trip")
	assert.Equal(t, body, *restored.GetDocumentation(), "documentation body must not be mutated during round-trip")
}

// TEST1128: When Documentation is nil, the serializer must omit the field entirely.
// There must be no "documentation":null — only absence.
func Test1128_cap_documentation_omitted_when_none(t *testing.T) {
	u, err := urn.NewCapUrnFromString(defTestUrn("undocumented"))
	require.NoError(t, err)
	c := NewCap(u, "Undocumented Cap", []string{"undocumented"})
	require.Nil(t, c.GetDocumentation())

	data, err := json.Marshal(c)
	require.NoError(t, err)
	assert.NotContains(t, string(data), "documentation",
		"documentation field must be omitted when nil, got: %s", string(data))

	var restored Cap
	require.NoError(t, json.Unmarshal(data, &restored))
	assert.Nil(t, restored.GetDocumentation())
}

// TEST1969: a cap's `dims` — the dims it was built from and the value chosen
// from each — survive a round-trip in order, under the wire key the registry
// publishes; a cap built from no dim carries no `dims` key; an entry with a key
// this capdag does not know is refused like an argument's, and so is one dim
// named twice. A cartridge re-serializes the caps it declares, so a dropped
// `dims` would leave its copy without them. The registry's wire shape
// (RegistryCapResponse, what a fetch parses) holds them the same way.
func Test1969_cap_dims_round_trip_in_order_and_refuse_what_they_cannot_hold(t *testing.T) {
	body := `{"urn":"cap:ask;constrained;in=\"media:enc=utf8\";language=en;out=\"media:enc=utf8\"","version":3,"title":"Ask","aliases":["ask-en"],"documentation":"Only about asking.","dims":[{"dim":"constrained","value":"constrained"},{"dim":"language","value":"en"}]}`
	expected := []media.DimRef{
		media.NewDimRef("constrained", "constrained"),
		media.NewDimRef("language", "en"),
	}
	var c Cap
	require.NoError(t, json.Unmarshal([]byte(body), &c), "a cap with dims parses")
	assert.Equal(t, expected, c.Dims)

	data, err := json.Marshal(&c)
	require.NoError(t, err)
	var back map[string]any
	require.NoError(t, json.Unmarshal(data, &back))
	assert.Equal(t, []any{
		map[string]any{"dim": "constrained", "value": "constrained"},
		map[string]any{"dim": "language", "value": "en"},
	}, back["dims"])
	var again Cap
	require.NoError(t, json.Unmarshal(data, &again), "parses again")
	assert.Equal(t, c.Dims, again.Dims)

	u, err := urn.NewCapUrnFromString("cap:effect=none")
	require.NoError(t, err)
	bare := NewCap(u, "Identity", []string{"identity"})
	bareData, err := json.Marshal(bare)
	require.NoError(t, err)
	var bareBack map[string]any
	require.NoError(t, json.Unmarshal(bareData, &bareBack))
	_, present := bareBack["dims"]
	assert.False(t, present, "a cap built from no dim carries no dims key: %s", string(bareData))

	extra := strings.Replace(body, `{"dim":"language","value":"en"}`, `{"dim":"language","value":"en","version":1}`, 1)
	var refused Cap
	err = json.Unmarshal([]byte(extra), &refused)
	require.Error(t, err, "an unknown dims key is refused")
	assert.Contains(t, err.Error(), "version")

	twice := strings.Replace(body, `{"dim":"constrained","value":"constrained"}`, `{"dim":"language","value":"es"}`, 1)
	err = json.Unmarshal([]byte(twice), &refused)
	require.Error(t, err, "one dim named twice is refused")
	assert.Contains(t, err.Error(), "dim 'language' is named more than once")

	var wire RegistryCapResponse
	require.NoError(t, json.Unmarshal([]byte(body), &wire), "a published cap body, its numeric version included, parses")
	fetched, err := wire.ToCap()
	require.NoError(t, err)
	assert.Equal(t, expected, fetched.Dims)
	assert.Equal(t, uint32(3), fetched.Version)
	require.Error(t, json.Unmarshal([]byte(extra), &RegistryCapResponse{}),
		"an unknown dims key is refused on the registry's wire shape too")
	var twiceWire RegistryCapResponse
	require.NoError(t, json.Unmarshal([]byte(twice), &twiceWire))
	_, err = twiceWire.ToCap()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dim 'language' is named more than once")
}

// TEST1129: A capfab-shaped JSON document with a documentation field
// must deserialize into a Cap with the body intact.
func Test1129_cap_documentation_parses_from_capfab_json(t *testing.T) {
	raw := `{"urn":"cap:in=\"media:enc=utf8\";docparse;out=\"media:enc=utf8\"","title":"Doc Parse","aliases":["docparse"],"cap_description":"short","documentation":"## Heading\n\nbody text","metadata":{},"args":[{"media_urn":"media:enc=utf8","name":"input","required":true,"sources":[{"stdin":"media:enc=utf8"}]}],"outputs":[{"media_urn":"media:enc=utf8","name":"output","output_description":"output"}]}`
	var c Cap
	require.NoError(t, json.Unmarshal([]byte(raw), &c), "must parse capfab-shaped JSON")
	require.NotNil(t, c.GetDocumentation())
	assert.Equal(t, "## Heading\n\nbody text", *c.GetDocumentation())
	assert.Equal(t, "short", *c.CapDescription)
}

// TEST1130: Documentation set/clear lifecycle must not cross-contaminate cap_description.
func Test1130_cap_documentation_set_and_clear_lifecycle(t *testing.T) {
	u, err := urn.NewCapUrnFromString(defTestUrn("lifecycle"))
	require.NoError(t, err)
	short := "short"
	c := &Cap{Urn: u, Title: "Lifecycle", Aliases: []string{"lifecycle"}, CapDescription: &short}

	assert.Equal(t, "short", *c.CapDescription)
	assert.Nil(t, c.GetDocumentation())

	c.SetDocumentation("long body")
	assert.Equal(t, "long body", *c.GetDocumentation())
	// setter must not touch cap_description
	assert.Equal(t, "short", *c.CapDescription)

	c.ClearDocumentation()
	assert.Nil(t, c.GetDocumentation())
	// clearer must not touch cap_description
	assert.Equal(t, "short", *c.CapDescription)
}

// TEST6251: Cap.Version zero value is omitted on serialize and defaults to 0 on deserialize.
func Test6251_cap_version_zero_round_trip(t *testing.T) {
	u, err := urn.NewCapUrnFromString(defTestUrn("versioned"))
	require.NoError(t, err)
	c := NewCap(u, "Versioned Cap", []string{"versioned"})
	require.Equal(t, uint32(0), c.Version, "new cap must have Version 0")

	data, err := json.Marshal(c)
	require.NoError(t, err)
	assert.NotContains(t, string(data), `"version"`,
		"version must be omitted when 0, got: %s", string(data))

	var restored Cap
	require.NoError(t, json.Unmarshal(data, &restored))
	assert.Equal(t, uint32(0), restored.Version, "deserialized cap must have Version 0 when field absent")
}

// TEST6255: Cap.Version non-zero value round-trips through JSON serialize/deserialize.
func Test6255_cap_version_nonzero_round_trip(t *testing.T) {
	u, err := urn.NewCapUrnFromString(defTestUrn("versioned"))
	require.NoError(t, err)
	c := NewCap(u, "Versioned Cap", []string{"versioned"})
	c.Version = 3

	data, err := json.Marshal(c)
	require.NoError(t, err)
	assert.Contains(t, string(data), `"version":3`,
		"version must be present when non-zero, got: %s", string(data))

	var restored Cap
	require.NoError(t, json.Unmarshal(data, &restored))
	assert.Equal(t, uint32(3), restored.Version, "deserialized cap must have Version 3")
}

// TEST6259: Cap j s o n round trip
func Test6259_CapJSONRoundTrip(t *testing.T) {
	id, err := urn.NewCapUrnFromString(capTestUrn("test"))
	require.NoError(t, err)

	cap := NewCap(id, "Test Cap", []string{"test-command"})
	cliFlag := "--input"
	pos := 0
	inputTextDesc2 := "Input text"
	cap.AddArg(CapArg{
		MediaUrn:       standard.MediaString,
		Required:       true,
		Sources:        []ArgSource{{CliFlag: &cliFlag}, {Position: &pos}},
		ArgDescription: &inputTextDesc2,
	})
	cap.AddOutput(*NewCapOutput(standard.MediaJSON, "output", "Output object"))

	// Serialize to JSON
	jsonData, err := json.Marshal(cap)
	require.NoError(t, err)

	// Deserialize
	var deserialized Cap
	err = json.Unmarshal(jsonData, &deserialized)
	require.NoError(t, err)

	// Verify key fields
	assert.Equal(t, cap.Title, deserialized.Title)
	assert.Equal(t, cap.Aliases, deserialized.Aliases)
	assert.Equal(t, len(cap.GetArgs()), len(deserialized.GetArgs()))
	assert.Equal(t, cap.GetArgs()[0].MediaUrn, deserialized.GetArgs()[0].MediaUrn)
	assert.Equal(t, cap.MainOutput().MediaUrn, deserialized.MainOutput().MediaUrn)
}

// Bifaci v4: CapArg.StreamUrn / CapArg.IsMainInput.
// No numbered Rust test exists for these two pure accessors as of the v3
// diff (src/cap/definition.rs) — they are exercised indirectly by consumers
// in other subsystems (machine::resolve, machine::realize,
// orchestrator::parser, planner::plan_builder). These are plain Go unit
// tests pinning the same semantics described in the Rust doc comments.

// TestStreamUrn_PrefersStdinSourceOverSlotMediaUrn mirrors Rust stream_urn():
// when an arg declares a Stdin source, StreamUrn returns the STDIN URN, not
// the declared slot media_urn, even when the two differ (e.g. a file-path
// slot whose piped content is a pdf-stream).
func TestStreamUrn_PrefersStdinSourceOverSlotMediaUrn(t *testing.T) {
	stdinUrn := "media:enc=binary;pdf-stream"
	arg := CapArg{
		MediaUrn: "media:file-path",
		Required: true,
		Sources:  []ArgSource{{Stdin: &stdinUrn}},
	}
	assert.Equal(t, stdinUrn, arg.StreamUrn())
	assert.NotEqual(t, arg.MediaUrn, arg.StreamUrn())
}

// TestStreamUrn_FallsBackToSlotMediaUrnWhenNoStdinSource mirrors Rust
// stream_urn(): a cap need not declare any Stdin source at all — a
// producer-fed arg (position/cli_flag only) is delivered by its declared
// slot media_urn.
func TestStreamUrn_FallsBackToSlotMediaUrnWhenNoStdinSource(t *testing.T) {
	flag := "--input"
	arg := CapArg{
		MediaUrn: "media:string",
		Required: true,
		Sources:  []ArgSource{{CliFlag: &flag}},
	}
	assert.Equal(t, "media:string", arg.StreamUrn())
}

// TestStreamUrn_NoSources mirrors Rust stream_urn(): with zero sources
// declared, the slot media_urn is still returned (never panics, never
// defaults to something else).
func TestStreamUrn_NoSources(t *testing.T) {
	arg := CapArg{MediaUrn: "media:string", Required: true}
	assert.Equal(t, "media:string", arg.StreamUrn())
}

// TestIsMainInput_TrueWhenStdinUrnIsEquivalentToInSpec mirrors Rust
// is_main_input(): the arg's Stdin source URN is compared to in_spec by
// tagged-URN EQUIVALENCE, not string equality — reordered tags still match.
func TestIsMainInput_TrueWhenStdinUrnIsEquivalentToInSpec(t *testing.T) {
	inSpec, err := urn.NewMediaUrnFromString("media:enc=utf8;fmt=json;record")
	require.NoError(t, err)

	stdinUrn := "media:record;fmt=json;enc=utf8" // same tags, different order
	arg := CapArg{
		MediaUrn: "media:record;fmt=json;enc=utf8",
		Required: true,
		Sources:  []ArgSource{{Stdin: &stdinUrn}},
	}
	assert.True(t, arg.IsMainInput(inSpec))
}

// TestIsMainInput_UsesStdinUrnNotDeclaredSlotUrn mirrors Rust
// is_main_input(): the DECLARED slot media_urn may differ from the stdin
// URN (e.g. a file-path slot whose piped content is a pdf-stream) — only
// the stdin URN is compared against in_spec, never the slot URN.
func TestIsMainInput_UsesStdinUrnNotDeclaredSlotUrn(t *testing.T) {
	inSpec, err := urn.NewMediaUrnFromString("media:enc=binary;pdf-stream")
	require.NoError(t, err)

	stdinUrn := "media:enc=binary;pdf-stream"
	arg := CapArg{
		MediaUrn: "media:file-path", // declared slot URN differs from in_spec
		Required: true,
		Sources:  []ArgSource{{Stdin: &stdinUrn}},
	}
	assert.True(t, arg.IsMainInput(inSpec))

	// Confirm the declared slot URN alone would NOT have matched in_spec —
	// proves the comparison genuinely reads the stdin source, not MediaUrn.
	slotUrn, err := urn.NewMediaUrnFromString(arg.MediaUrn)
	require.NoError(t, err)
	assert.False(t, slotUrn.IsEquivalent(inSpec))
}

// TestIsMainInput_FalseWithoutStdinSource mirrors Rust is_main_input(): an
// arg delivered only by position/cli_flag is never the main input, no
// matter how its declared media_urn compares to in_spec.
func TestIsMainInput_FalseWithoutStdinSource(t *testing.T) {
	inSpec, err := urn.NewMediaUrnFromString("media:string")
	require.NoError(t, err)

	pos := 0
	arg := CapArg{
		MediaUrn: "media:string",
		Required: true,
		Sources:  []ArgSource{{Position: &pos}},
	}
	assert.False(t, arg.IsMainInput(inSpec))
}

// TestIsMainInput_FalseWhenStdinUrnDiffersFromInSpec mirrors Rust
// is_main_input(): a Stdin source whose URN is not equivalent to in_spec
// does not make the arg the main input (e.g. a secondary stdin-fed arg in
// a distinct-URN convergence).
func TestIsMainInput_FalseWhenStdinUrnDiffersFromInSpec(t *testing.T) {
	inSpec, err := urn.NewMediaUrnFromString("media:enc=utf8;fmt=json;record")
	require.NoError(t, err)

	stdinUrn := "media:string"
	arg := CapArg{
		MediaUrn: "media:string",
		Required: true,
		Sources:  []ArgSource{{Stdin: &stdinUrn}},
	}
	assert.False(t, arg.IsMainInput(inSpec))
}

// TestIsMainInput_NilInSpecIsFalse: is_main_input must FAIL HARD toward
// false, never panic, when handed a nil in_spec.
func TestIsMainInput_NilInSpecIsFalse(t *testing.T) {
	stdinUrn := "media:string"
	arg := CapArg{
		MediaUrn: "media:string",
		Required: true,
		Sources:  []ArgSource{{Stdin: &stdinUrn}},
	}
	assert.False(t, arg.IsMainInput(nil))
}

// TestIsMainInput_InvalidStdinUrnIsIgnoredNotFatal mirrors Rust
// is_main_input(): MediaUrn::from_string failing on a malformed stdin URN
// is treated as non-matching (via .unwrap_or(false)), not a panic/crash —
// the search continues to other sources instead of failing hard, matching
// the reference's explicit fallback-to-false on parse failure.
func TestIsMainInput_InvalidStdinUrnIsIgnoredNotFatal(t *testing.T) {
	inSpec, err := urn.NewMediaUrnFromString("media:string")
	require.NoError(t, err)

	malformed := "not-a-valid-urn-at-all"
	arg := CapArg{
		MediaUrn: "media:string",
		Required: true,
		Sources:  []ArgSource{{Stdin: &malformed}},
	}
	assert.False(t, arg.IsMainInput(inSpec))
}

// ===========================================================================
// Shared parity tests 7100-7104: CapArg.StreamUrn / CapArg.IsMainInput.
// Same substantive assertions in every capdag mirror (rust, go, js, objc, py).
// ===========================================================================

// TEST7100: StreamUrn returns the Stdin source's URN when it differs from the
// declared slot media_urn — the stdin URN, not the slot URN, is what the
// runtime demuxes the arg's input stream by.
func Test7100_StreamUrnReturnsStdinSourceUrnWhenItDiffersFromSlotUrn(t *testing.T) {
	stdinUrn := "media:document;ext=pdf;pdf-stream"
	arg := CapArg{
		MediaUrn: "media:enc=utf8;file-path",
		Required: true,
		Sources:  []ArgSource{{Stdin: &stdinUrn}},
	}
	assert.Equal(t, "media:document;ext=pdf;pdf-stream", arg.StreamUrn())
	assert.NotEqual(t, arg.MediaUrn, arg.StreamUrn())
}

// TEST7101: StreamUrn falls back to the declared slot media_urn when the arg
// declares no Stdin source — a producer-fed arg may be delivered by its
// declared URN without ever appearing on stdin.
func Test7101_StreamUrnFallsBackToDeclaredMediaUrnWithoutStdinSource(t *testing.T) {
	flag := "--system-prompt"
	arg := CapArg{
		MediaUrn: "media:enc=utf8;system-prompt",
		Required: true,
		Sources:  []ArgSource{{CliFlag: &flag}},
	}
	assert.Equal(t, "media:enc=utf8;system-prompt", arg.StreamUrn())
}

// TEST7102: IsMainInput is true when the Stdin URN is order-theoretically
// EQUIVALENT to the cap's in= spec even when the two strings list their tags
// in a different order — the comparison is the MediaUrn equivalence
// predicate, never a string comparison.
func Test7102_IsMainInputTrueOnTagOrderInsensitiveEquivalenceToInSpec(t *testing.T) {
	inSpec, err := urn.NewMediaUrnFromString("media:document;ext=pdf;pdf-stream")
	require.NoError(t, err)

	stdinUrn := "media:pdf-stream;document;ext=pdf" // same tags, different order
	arg := CapArg{
		MediaUrn: "media:enc=utf8;file-path",
		Required: true,
		Sources:  []ArgSource{{Stdin: &stdinUrn}},
	}
	assert.True(t, arg.IsMainInput(inSpec))
	// The raw strings genuinely differ — proves the match is equivalence,
	// not string equality.
	assert.NotEqual(t, inSpec.String(), stdinUrn)
}

// TEST7103: IsMainInput is false for cli_flag-only and position-only args
// (no Stdin source means never the main input, whatever the declared slot
// URN says), and false when the Stdin URN is not equivalent to in=.
func Test7103_IsMainInputFalseWithoutEquivalentStdinSource(t *testing.T) {
	inSpec, err := urn.NewMediaUrnFromString("media:document;ext=pdf;pdf-stream")
	require.NoError(t, err)

	flag := "--input"
	cliFlagOnly := CapArg{
		MediaUrn: "media:document;ext=pdf;pdf-stream", // slot URN even matches in= — irrelevant
		Required: true,
		Sources:  []ArgSource{{CliFlag: &flag}},
	}
	assert.False(t, cliFlagOnly.IsMainInput(inSpec))

	pos := 0
	positionOnly := CapArg{
		MediaUrn: "media:document;ext=pdf;pdf-stream",
		Required: true,
		Sources:  []ArgSource{{Position: &pos}},
	}
	assert.False(t, positionOnly.IsMainInput(inSpec))

	mismatchedStdin := "media:enc=utf8;system-prompt"
	nonEquivalentStdin := CapArg{
		MediaUrn: "media:enc=utf8;system-prompt",
		Required: false,
		Sources:  []ArgSource{{Stdin: &mismatchedStdin}},
	}
	assert.False(t, nonEquivalentStdin.IsMainInput(inSpec))
}

// TEST7104: A realistic multi-arg cap (one stdin main input; one required,
// defaultless cli_flag arg; several defaulted cli_flag args): exactly one
// arg is the main input, and partitioning the remaining args by
// required-without-default vs has-default yields the expected sets.
func Test7104_MultiArgCapExactlyOneMainInputAndPartitionOfRest(t *testing.T) {
	inSpec, err := urn.NewMediaUrnFromString("media:document;ext=pdf;pdf-stream")
	require.NoError(t, err)

	mainStdin := "media:pdf-stream;document;ext=pdf"
	mainFlag := "--input"
	questionFlag := "--question"
	maxTokensFlag := "--max-tokens"
	temperatureFlag := "--temperature"
	systemPromptFlag := "--system-prompt"

	args := []CapArg{
		{
			MediaUrn: "media:enc=utf8;file-path",
			Required: true,
			// Main input may ALSO be delivered by cli-flag; stdin is the
			// defining route.
			Sources: []ArgSource{{Stdin: &mainStdin}, {CliFlag: &mainFlag}},
		},
		{
			MediaUrn: "media:enc=utf8;question",
			Required: true,
			Sources:  []ArgSource{{CliFlag: &questionFlag}},
		},
		{
			MediaUrn:     "media:max-tokens;numeric",
			Required:     false,
			Sources:      []ArgSource{{CliFlag: &maxTokensFlag}},
			DefaultValue: float64(1024),
		},
		{
			MediaUrn:     "media:numeric;temperature",
			Required:     false,
			Sources:      []ArgSource{{CliFlag: &temperatureFlag}},
			DefaultValue: 0.7,
		},
		{
			MediaUrn:     "media:enc=utf8;system-prompt",
			Required:     false,
			Sources:      []ArgSource{{CliFlag: &systemPromptFlag}},
			DefaultValue: "You are a helpful assistant.",
		},
	}

	var mainInputs []string
	var requiredWithoutDefault []string
	var withDefault []string
	for i := range args {
		arg := &args[i]
		if arg.IsMainInput(inSpec) {
			mainInputs = append(mainInputs, arg.MediaUrn)
			continue
		}
		if arg.Required && arg.DefaultValue == nil {
			requiredWithoutDefault = append(requiredWithoutDefault, arg.MediaUrn)
		} else if arg.DefaultValue != nil {
			withDefault = append(withDefault, arg.MediaUrn)
		}
	}

	assert.Equal(t, []string{"media:enc=utf8;file-path"}, mainInputs,
		"exactly one arg must be the main input")
	assert.Equal(t, []string{"media:enc=utf8;question"}, requiredWithoutDefault)
	assert.Equal(t, []string{
		"media:max-tokens;numeric",
		"media:numeric;temperature",
		"media:enc=utf8;system-prompt",
	}, withDefault)
}

// TEST8065: cardinality follows the declared main input even when another
// stdin-capable argument appears first.
func Test8065_SequenceShapeUsesMainInputIdentityNotArgumentOrder(t *testing.T) {
	capUrn := urn.NewCapUrn(
		"media:enc=utf8",
		"media:enc=utf8;result",
		map[string]taggedurn.Constraint{"op": taggedurn.Exact("ordered")},
	)
	secondaryStdin := "media:enc=utf8;context"
	mainStdin := "media:enc=utf8"
	capDef := NewCapWithArgs(capUrn, "Ordered args", []string{"ordered"}, []CapArg{
		{
			MediaUrn: "media:enc=utf8;context",
			Required: false,
			Sources:  []ArgSource{{Stdin: &secondaryStdin}},
		},
		{
			MediaUrn:   "media:enc=utf8",
			Required:   true,
			IsSequence: true,
			Sources:    []ArgSource{{Stdin: &mainStdin}},
		},
	})

	inputIsSequence, outputIsSequence := capDef.SequenceShape()
	assert.True(t, inputIsSequence)
	assert.False(t, outputIsSequence)
}

// TEST8066: a void-input cap has scalar input cardinality without inventing an arg.
func Test8066_VoidInputSequenceShapeIsScalarWithoutArguments(t *testing.T) {
	capUrn := urn.NewCapUrn(
		standard.MediaVoid,
		"media:time",
		map[string]taggedurn.Constraint{"op": taggedurn.Exact("clock")},
	)
	capDef := NewCap(capUrn, "Clock", []string{"clock"})

	inputIsSequence, outputIsSequence := capDef.SequenceShape()
	assert.False(t, inputIsSequence)
	assert.False(t, outputIsSequence)
}

// TEST7150: a cap's OUTPUT survives a manifest round-trip, under the wire
// key names the other implementations read.
func Test7150_CapOutputSurvivesSerializationRoundtrip(t *testing.T) {
	capUrn, err := urn.NewCapUrnFromString(`cap:in="media:enc=utf8;in";out="media:enc=utf8;tag";tag`)
	require.NoError(t, err)
	c := NewCap(capUrn, "tag", []string{"tag"})
	c.AddOutput(*NewCapOutput("media:enc=utf8;tag", "output", "One of 'positive', 'neutral', or 'negative'."))

	raw, err := json.Marshal(c)
	require.NoError(t, err)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(raw, &decoded))

	outputs, ok := decoded["outputs"].([]any)
	require.True(t, ok, "a cap that declares an output must serialize its outputs")
	require.Len(t, outputs, 1)
	_, single := decoded["output"]
	assert.False(t, single, "the single-output key is gone")
	output, ok := outputs[0].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "output", output["name"])
	assert.Equal(t, false, output["optional"])
	_, carries := output["carries"]
	assert.False(t, carries, "an output that carries its own URN says nothing about it")
	assert.Equal(t, "media:enc=utf8;tag", output["media_urn"])
	assert.Equal(t, "One of 'positive', 'neutral', or 'negative'.", output["output_description"])

	var back Cap
	require.NoError(t, json.Unmarshal(raw, &back))
	require.NotNil(t, back.MainOutput(), "output survives the round-trip")
	assert.Equal(t, "media:enc=utf8;tag", back.MainOutput().MediaUrn)
	assert.False(t, back.MainOutput().IsSequence)

	// A cap with no output must not carry the key at all.
	identityUrn, err := urn.NewCapUrnFromString(standard.CapIdentity)
	require.NoError(t, err)
	bare := NewCap(identityUrn, "Identity", []string{"identity"})
	bareRaw, err := json.Marshal(bare)
	require.NoError(t, err)
	var bareDecoded map[string]any
	require.NoError(t, json.Unmarshal(bareRaw, &bareDecoded))
	_, present := bareDecoded["outputs"]
	assert.False(t, present, "a cap without an output must omit the key")
}

// TEST7151: `is_sequence` is serialized even when false, on both CapArg and
// CapOutput.
//
// It is not a `skip_serializing_if` field. Mirrors that omitted it produced a
// manifest for the identical cap that differed from this one's bytes, which is
// how a cross-language manifest comparison finds drift that every per-mirror
// test passes through.
func Test7151_IsSequenceIsSerializedEvenWhenFalse(t *testing.T) {
	stdin := "media:enc=utf8;in"
	arg := NewCapArg("media:enc=utf8;in", "input", true, []ArgSource{{Stdin: &stdin}})
	argRaw, err := json.Marshal(arg)
	require.NoError(t, err)
	var argDecoded map[string]any
	require.NoError(t, json.Unmarshal(argRaw, &argDecoded))
	value, present := argDecoded["is_sequence"]
	require.True(t, present, "CapArg must write is_sequence even when false")
	assert.Equal(t, false, value)

	output := NewCapOutput("media:enc=utf8;tag", "output", "a tag")
	outputRaw, err := json.Marshal(output)
	require.NoError(t, err)
	var outputDecoded map[string]any
	require.NoError(t, json.Unmarshal(outputRaw, &outputDecoded))
	value, present = outputDecoded["is_sequence"]
	require.True(t, present, "CapOutput must write is_sequence even when false")
	assert.Equal(t, false, value)
}

// TEST12713: every definition this library builds in passes the rules it
// holds everyone else's definitions to. (This library builds identity and
// the two fabric look-ups in.)
func Test12713_built_in_definitions_pass_the_definition_rules(t *testing.T) {
	identity, err := IdentityCap()
	require.NoError(t, err)
	for _, c := range []*Cap{identity, LookupCapFabricCap(), LookupMediaDefFabricCap()} {
		assert.NoError(t, ValidateCapDefinition(c), c.UrnString())
	}
	// Identity's `out=` is not void, so it declares its one output.
	require.NotNil(t, identity.MainOutput())
	assert.Equal(t, "output", identity.MainOutput().GetName())
}

// TEST1983: a cap's default model is its model-spec argument's default, the
// value a run uses; a cap with no model-spec argument has none, and a cap that
// declares two is an error naming it. A body that still carries a stored
// `default_model_spec` is read, and the stored value is not used.
func Test1983_TheDefaultModelIsTheModelSpecArgumentsDefault(t *testing.T) {
	parse := func(args string, extra string) *Cap {
		var c Cap
		body := `{"urn":"cap:in=\"media:enc=utf8;text=prose\";generate;out=\"media:enc=utf8;ext=txt;text=prose\"","title":"Generate","aliases":["generate"],"args":` + args + extra + `}`
		require.NoError(t, json.Unmarshal([]byte(body), &c))
		return &c
	}
	prompt := `{"media_urn":"media:enc=utf8;text=prose","name":"prompt","required":true,"sources":[{"stdin":"media:enc=utf8;text=prose"}]}`
	model := func(name, defaultValue string) string {
		arg := `{"media_urn":"media:candle;enc=utf8;llm;model-spec","name":"` + name + `","required":false,"sources":[{"cli_flag":"--` + name + `"}]`
		if defaultValue != "" {
			arg += `,"default_value":"` + defaultValue + `"`
		}
		return arg + `}`
	}

	withDefault := parse(`[`+prompt+`,`+model("model-spec", "hf:a/b")+`]`, "")
	spec, err := withDefault.DefaultModelSpec()
	require.NoError(t, err)
	require.NotNil(t, spec)
	assert.Equal(t, "hf:a/b", *spec)
	arg, err := withDefault.ModelSpecArg()
	require.NoError(t, err)
	assert.Equal(t, "model-spec", arg.Name)

	noModel := parse(`[`+prompt+`]`, "")
	spec, err = noModel.DefaultModelSpec()
	require.NoError(t, err)
	assert.Nil(t, spec)

	two := parse(`[`+prompt+`,`+model("model-a", "")+`,`+model("model-b", "")+`]`, "")
	_, err = two.DefaultModelSpec()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "declares two model-spec arguments")

	stored := parse(`[`+prompt+`]`, `,"default_model_spec":"hf:stored/model"`)
	spec, err = stored.DefaultModelSpec()
	require.NoError(t, err)
	assert.Nil(t, spec, "a stored default is not the cap's")
}

// TEST7280: RULE13 holds each alias as written: one with an upper-case letter,
// ASCII or not, is refused naming it, never lowered
func Test7280_alias_with_upper_case_letter_refused(t *testing.T) {
	body := func(alias string) []byte {
		return []byte(`{"urn":"cap:effect=none","title":"Identity","aliases":["` + alias + `"]}`)
	}
	for _, alias := range []string{"JSONDoc", "Kind"} {
		var c Cap
		err := json.Unmarshal(body(alias), &c)
		require.Error(t, err, "an alias with an upper-case letter is refused")
		assert.Contains(t, err.Error(),
			"RULE13: Capability 'cap:effect=none' has alias '"+alias+"', which is not lowercase [a-z0-9._-]+")
	}
	var c Cap
	require.NoError(t, json.Unmarshal(body("json-doc"), &c), "a lowercase alias parses")
	assert.Equal(t, []string{"json-doc"}, c.Aliases)
}
