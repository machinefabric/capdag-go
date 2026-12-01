package media

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/machinefabric/capdag-go/standard"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// -------------------------------------------------------------------------
// Media URN resolution tests
// -------------------------------------------------------------------------

// Helper to create a test registry pre-seeded with the baseline media defs
// Returns a FabricRegistry pre-seeded with the small set of
// abstract value-type specs the bulk of the spec_test suite refers
// to. Tests that exercise specific seeded-spec roundtrip semantics
// (Test088, Test089) skip this helper and seed their own registry
// inline so the test reads as a self-contained statement of what
// the registry must round-trip. Long-term the goal is to migrate
// every test to explicit per-test seeding (mirroring the Rust
// reference's discipline); leaving the helper in place avoids a
// big-bang rewrite of unrelated tests.
func testRegistry(t *testing.T) *testMediaDefSource {
	t.Helper()
	registry := newTestMediaDefSource()
	for _, def := range []MediaDef{
		{Urn: "media:enc=utf8", MediaType: "text/plain", ProfileURI: "https://capdag.com/schema/string"},
		{Urn: "media:enc=utf8;record", MediaType: "application/json", ProfileURI: "https://capdag.com/schema/object"},
		{Urn: "media:", MediaType: "application/octet-stream"},
	} {
		if err := registry.AddSpec(def.ToStored()); err != nil {
			panic(err)
		}
	}
	return registry
}

// TEST88: Resolving a media URN seeded into the registry returns the seeded spec verbatim. A regression in the registry-resolution path would surface as a `None`-shaped result here, since there is no local-override fallback to mask it.
func Test088_resolve_seeded_spec(t *testing.T) {
	registry := testRegistry(t)
	if err := registry.AddSpec(MediaDef{
		Urn:       "media:enc=utf8",
		MediaType: "text/plain",
		Title:     "Textable",
	}.ToStored()); err != nil {
		panic(err)
	}
	resolved := oneDefinition(t)(ResolveMediaUrn("media:enc=utf8", registry))
	assert.Equal(t, "text/plain", resolved.MediaType)
	assert.Empty(t, resolved.ProfileURI, "abstract value-type spec carries no profile_uri")
}

// TEST89: A seeded record-shaped media def carries its schema and profile_uri intact through resolution. Catches a regression that dropped optional fields when copying into ResolvedMediaDef.
func Test089_resolve_seeded_record_spec(t *testing.T) {
	registry := testRegistry(t)
	schema := map[string]any{
		"type":       "object",
		"properties": map[string]any{"name": map[string]any{"type": "string"}},
	}
	if err := registry.AddSpec(MediaDef{
		Urn:        "media:json;output-spec;record",
		MediaType:  "application/json",
		Title:      "Output Spec",
		ProfileURI: "https://example.com/schema/output",
		Schema:     schema,
	}.ToStored()); err != nil {
		panic(err)
	}
	resolved := oneDefinition(t)(ResolveMediaUrn("media:json;output-spec;record", registry))
	assert.Equal(t, "application/json", resolved.MediaType)
	assert.Equal(t, "https://example.com/schema/output", resolved.ProfileURI)
	assert.Equal(t, schema, resolved.Schema)
}

// TEST6282: Test resolving a custom media URN from a registry-seeded media def
func Test6282_resolve_custom_media_def(t *testing.T) {
	registry := newTestMediaDefSource()
	if err := registry.AddSpec(StoredMediaDef{
		Urn:        "media:custom-spec;enc=utf8;fmt=json",
		MediaType:  "application/json",
		Title:      "Custom Spec",
		ProfileURI: "https://example.com/schema",
	}); err != nil {
		panic(err)
	}
	resolved := oneDefinition(t)(ResolveMediaUrn("media:custom-spec;enc=utf8;fmt=json", registry))
	require.NotNil(t, resolved)
	assert.Equal(t, "media:custom-spec;enc=utf8;fmt=json", resolved.SpecID)
	assert.Equal(t, "application/json", resolved.MediaType)
	assert.Equal(t, "https://example.com/schema", resolved.ProfileURI)
	assert.Nil(t, resolved.Schema)
}

// TEST6283: Test resolving a custom record media def carrying a schema from a registry-seeded media def
func Test6283_resolve_custom_with_schema(t *testing.T) {
	registry := newTestMediaDefSource()
	schema := map[string]any{
		"type":       "object",
		"properties": map[string]any{"name": map[string]any{"type": "string"}},
	}
	if err := registry.AddSpec(StoredMediaDef{
		Urn:        "media:enc=utf8;fmt=json;output-spec;record",
		MediaType:  "application/json",
		Title:      "Output Spec",
		ProfileURI: "https://example.com/schema/output",
		Schema:     schema,
	}); err != nil {
		panic(err)
	}
	resolved := oneDefinition(t)(ResolveMediaUrn("media:enc=utf8;fmt=json;output-spec;record", registry))
	require.NotNil(t, resolved)
	assert.Equal(t, "media:enc=utf8;fmt=json;output-spec;record", resolved.SpecID)
	assert.Equal(t, "application/json", resolved.MediaType)
	assert.Equal(t, "https://example.com/schema/output", resolved.ProfileURI)
	require.NotNil(t, resolved.Schema)
	schemaMap, ok := resolved.Schema.(map[string]any)
	require.True(t, ok, "resolved schema must be an object")
	assert.Equal(t, "object", schemaMap["type"])
}

// TESTs 090-092, 094 (deleted): exercised the legacy "local
// `media_defs` overrides registry" path. The unified registry is
// the only source of media defs in the new regime — there is no
// override layer to test. The seeded-spec roundtrip property is
// already covered by Test088 (above) and Test089 in the
// MediaDef block below. Rust dropped these for the same
// reason; this deletion keeps the Go mirror in parity with the
// Rust reference and the Python mirror.

// TEST93: Test resolving unknown media URN fails with UnresolvableMediaUrn error
func Test93_resolve_unresolvable_fails_hard(t *testing.T) {
	registry := testRegistry(t)
	// URN not in local media_defs and not in registry - FAIL HARD
	_, err := ResolveMediaUrn("media:completely-unknown-urn-not-in-registry", registry)
	require.Error(t, err, "unknown URN must produce an error")
	var defErr *MediaDefError
	require.ErrorAs(t, err, &defErr)
	assert.Equal(t, MediaDefUnresolvable, defErr.Kind)
	assert.Equal(t, "media:completely-unknown-urn-not-in-registry", defErr.MediaUrn)
	assert.Equal(t, "media:completely-unknown-urn-not-in-registry", defErr.Shape)
}

// TEST094 (deleted): see the consolidated note above with TESTs
// 090-092 — the override semantics it tested no longer exist.

// -------------------------------------------------------------------------
// MediaDef serialization tests
// -------------------------------------------------------------------------

// TEST95: Test MediaDef serializes with required fields and skips None fields
func Test095_media_def_def_serialize(t *testing.T) {
	def := MediaDef{
		Urn:         "media:test;json",
		MediaType:   "application/json",
		Title:       "Test Media",
		ProfileURI:  "https://example.com/profile",
		Schema:      nil,
		Description: "",
		Validation:  nil,
		Metadata:    nil,
		Extensions:  []string{},
	}
	jsonBytes, err := json.Marshal(def)
	require.NoError(t, err)
	jsonStr := string(jsonBytes)

	assert.Contains(t, jsonStr, `"urn":"media:test;json"`)
	assert.Contains(t, jsonStr, `"media_type":"application/json"`)
	assert.Contains(t, jsonStr, `"profile_uri":"https://example.com/profile"`)
	assert.Contains(t, jsonStr, `"title":"Test Media"`)
	// Empty/nil fields use omitempty - check they're omitted or empty
	// Schema is nil - omitempty skips it
	// Description is empty string - may or may not be omitted depending on tag
}

// TEST96: Test deserializing MediaDef from JSON object
func Test096_media_def_def_deserialize(t *testing.T) {
	jsonStr := `{"urn":"media:test;json","media_type":"application/json","title":"Test"}`
	var def MediaDef
	err := json.Unmarshal([]byte(jsonStr), &def)
	require.NoError(t, err)
	assert.Equal(t, "media:test;json", def.Urn)
	assert.Equal(t, "application/json", def.MediaType)
	assert.Equal(t, "Test", def.Title)
	assert.Equal(t, "", def.ProfileURI)
}

// -------------------------------------------------------------------------
// Duplicate URN validation tests
// -------------------------------------------------------------------------

// TEST97: Test duplicate URN validation catches duplicates
func Test097_validate_no_duplicate_urns_catches_duplicates(t *testing.T) {
	mediaDefs := []MediaDef{
		NewMediaDefWithTitle("media:dup;json", "application/json", "", "First"),
		NewMediaDefWithTitle("media:dup;json", "application/json", "", "Second"), // duplicate
	}
	err := ValidateNoMediaDefDuplicates(mediaDefs)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "media:dup;json")
	assert.Contains(t, err.Error(), "duplicate")
}

// TEST98: Test duplicate URN validation passes for unique URNs
func Test098_validate_no_duplicate_urns_passes_for_unique(t *testing.T) {
	mediaDefs := []MediaDef{
		NewMediaDefWithTitle("media:first;json", "application/json", "", "First"),
		NewMediaDefWithTitle("media:second;json", "application/json", "", "Second"),
	}
	err := ValidateNoMediaDefDuplicates(mediaDefs)
	require.NoError(t, err)
}

// -------------------------------------------------------------------------
// ResolvedMediaDef tests
// -------------------------------------------------------------------------

// TEST99: A media def with no enc= tag is not text-representable. The old
// is_binary/is_text axis is gone; text is identified by the presence of an
// encoding (HasEncoding), so "binary" is simply the absence of one.
func Test99_resolved_is_binary(t *testing.T) {
	resolved := &ResolvedMediaDef{
		SpecID:      "media:",
		MediaType:   "application/octet-stream",
		ProfileURI:  "",
		Schema:      nil,
		Title:       "",
		Description: "",
		Validation:  nil,
		Metadata:    nil,
		Extensions:  []string{},
	}
	assert.False(t, resolved.HasEncoding(), "media: with no enc= tag is not text-representable")
	assert.False(t, resolved.IsRecord())
	assert.False(t, resolved.IsJSON())
}

// TEST100: Test ResolvedMediaDef is_record returns true when record marker is present
func Test100_resolved_is_map(t *testing.T) {
	resolved := &ResolvedMediaDef{
		SpecID:      standard.MediaJSON, // "media:enc=utf8;fmt=json;record"
		MediaType:   "application/json",
		ProfileURI:  "",
		Schema:      nil,
		Title:       "",
		Description: "",
		Validation:  nil,
		Metadata:    nil,
		Extensions:  []string{},
	}
	assert.True(t, resolved.IsRecord())
	assert.True(t, resolved.IsJSON())
	assert.True(t, resolved.IsScalar()) // record is still scalar (no list marker)
	assert.False(t, resolved.IsList())
}

// TEST101: Test ResolvedMediaDef is_scalar returns true when list marker is absent
func Test101_resolved_is_scalar(t *testing.T) {
	resolved := &ResolvedMediaDef{
		SpecID:      "media:enc=utf8",
		MediaType:   "text/plain",
		ProfileURI:  "",
		Schema:      nil,
		Title:       "",
		Description: "",
		Validation:  nil,
		Metadata:    nil,
		Extensions:  []string{},
	}
	assert.True(t, resolved.IsScalar())
	assert.False(t, resolved.IsRecord())
	assert.False(t, resolved.IsList())
}

// TEST102: Test ResolvedMediaDef is_list returns true when list marker is present
func Test102_resolved_is_list(t *testing.T) {
	resolved := &ResolvedMediaDef{
		SpecID:      "media:enc=utf8;list",
		MediaType:   "application/json",
		ProfileURI:  "",
		Schema:      nil,
		Title:       "",
		Description: "",
		Validation:  nil,
		Metadata:    nil,
		Extensions:  []string{},
	}
	assert.True(t, resolved.IsList())
	assert.False(t, resolved.IsRecord())
	assert.False(t, resolved.IsScalar())
}

// TEST103: Test ResolvedMediaDef is_json returns true when json tag is present
func Test103_resolved_is_json(t *testing.T) {
	resolved := &ResolvedMediaDef{
		SpecID:      "media:enc=utf8;fmt=json;record",
		MediaType:   "application/json",
		ProfileURI:  "",
		Schema:      nil,
		Title:       "",
		Description: "",
		Validation:  nil,
		Metadata:    nil,
		Extensions:  []string{},
	}
	assert.True(t, resolved.IsJSON())
	assert.True(t, resolved.IsRecord())
}

// TEST104: Test ResolvedMediaDef is_text returns true when enc tag is present
func Test104_resolved_is_text(t *testing.T) {
	resolved := &ResolvedMediaDef{
		SpecID:      "media:enc=utf8",
		MediaType:   "text/plain",
		ProfileURI:  "",
		Schema:      nil,
		Title:       "",
		Description: "",
		Validation:  nil,
		Metadata:    nil,
		Extensions:  []string{},
	}
	assert.True(t, resolved.HasEncoding(), "enc=utf8 means text-representable")
	assert.False(t, resolved.IsJSON())
}

// -------------------------------------------------------------------------
// Metadata propagation tests
// -------------------------------------------------------------------------

// TEST105: Test metadata propagates from media def def to resolved media def
func Test105_metadata_propagation(t *testing.T) {
	mediaDefs := []MediaDef{
		{
			Urn:         "media:custom-setting",
			MediaType:   "text/plain",
			Title:       "Custom Setting",
			ProfileURI:  "https://example.com/schema",
			Schema:      nil,
			Description: "A custom setting",
			Validation:  nil,
			Metadata: map[string]any{
				"category_key": "interface",
				"ui_type":      "SETTING_UI_TYPE_CHECKBOX",
			},
			Extensions: []string{},
		},
	}

	registry := testRegistry(t)
	for _, d := range mediaDefs {
		if err := registry.AddSpec(d.ToStored()); err != nil {
			panic(err)
		}
	}
	resolved := oneDefinition(t)(ResolveMediaUrn("media:custom-setting", registry))
	require.NotNil(t, resolved.Metadata)
	assert.Equal(t, "interface", resolved.Metadata["category_key"])
	assert.Equal(t, "SETTING_UI_TYPE_CHECKBOX", resolved.Metadata["ui_type"])
}

// TEST106: Test metadata and validation can coexist in media definition
func Test106_metadata_with_validation(t *testing.T) {
	minVal := 0.0
	maxVal := 100.0
	mediaDefs := []MediaDef{
		{
			Urn:         "media:bounded-number;numeric",
			MediaType:   "text/plain",
			Title:       "Bounded Number",
			ProfileURI:  "https://example.com/schema",
			Schema:      nil,
			Description: "",
			Validation: &MediaValidation{
				Min: &minVal,
				Max: &maxVal,
			},
			Metadata: map[string]any{
				"category_key": "inference",
				"ui_type":      "SETTING_UI_TYPE_SLIDER",
			},
			Extensions: []string{},
		},
	}

	registry := testRegistry(t)
	for _, d := range mediaDefs {
		if err := registry.AddSpec(d.ToStored()); err != nil {
			panic(err)
		}
	}
	resolved := oneDefinition(t)(ResolveMediaUrn("media:bounded-number;numeric", registry))

	// Verify validation
	require.NotNil(t, resolved.Validation)
	assert.Equal(t, 0.0, *resolved.Validation.Min)
	assert.Equal(t, 100.0, *resolved.Validation.Max)

	// Verify metadata
	require.NotNil(t, resolved.Metadata)
	assert.Equal(t, "inference", resolved.Metadata["category_key"])
}

// -------------------------------------------------------------------------
// Extension field tests
// -------------------------------------------------------------------------

// TEST107: Test extensions field propagates from media def def to resolved
func Test107_extensions_propagation(t *testing.T) {
	mediaDefs := []MediaDef{
		{
			Urn:         "media:custom-pdf",
			MediaType:   "application/pdf",
			Title:       "PDF Document",
			ProfileURI:  "https://capdag.com/schema/pdf",
			Schema:      nil,
			Description: "A PDF document",
			Validation:  nil,
			Metadata:    nil,
			Extensions:  []string{"pdf"},
		},
	}

	registry := testRegistry(t)
	for _, d := range mediaDefs {
		if err := registry.AddSpec(d.ToStored()); err != nil {
			panic(err)
		}
	}
	resolved := oneDefinition(t)(ResolveMediaUrn("media:custom-pdf", registry))
	assert.Equal(t, []string{"pdf"}, resolved.Extensions)
}

// TEST892: Test extensions serializes/deserializes correctly in MediaDef
func Test892_extensions_serialization(t *testing.T) {
	def := MediaDef{
		Urn:         "media:json-data",
		MediaType:   "application/json",
		Title:       "JSON Data",
		ProfileURI:  "https://example.com/profile",
		Schema:      nil,
		Description: "",
		Validation:  nil,
		Metadata:    nil,
		Extensions:  []string{"json"},
	}
	jsonBytes, err := json.Marshal(def)
	require.NoError(t, err)
	jsonStr := string(jsonBytes)
	assert.Contains(t, jsonStr, `"extensions":["json"]`)

	// Deserialize and verify
	var parsed MediaDef
	err = json.Unmarshal(jsonBytes, &parsed)
	require.NoError(t, err)
	assert.Equal(t, []string{"json"}, parsed.Extensions)
}

// TEST893: Test extensions can coexist with metadata and validation
func Test893_extensions_with_metadata_and_validation(t *testing.T) {
	minLen := 1
	maxLen := 1000
	mediaDefs := []MediaDef{
		{
			Urn:         "media:custom-output;json",
			MediaType:   "application/json",
			Title:       "Custom Output",
			ProfileURI:  "https://example.com/schema",
			Schema:      nil,
			Description: "",
			Validation: &MediaValidation{
				MinLength: &minLen,
				MaxLength: &maxLen,
			},
			Metadata: map[string]any{
				"category": "output",
			},
			Extensions: []string{"json"},
		},
	}

	registry := testRegistry(t)
	for _, d := range mediaDefs {
		if err := registry.AddSpec(d.ToStored()); err != nil {
			panic(err)
		}
	}
	resolved := oneDefinition(t)(ResolveMediaUrn("media:custom-output;json", registry))

	// Verify all fields are present
	require.NotNil(t, resolved.Validation)
	require.NotNil(t, resolved.Metadata)
	assert.Equal(t, []string{"json"}, resolved.Extensions)
}

// TEST894: Test multiple extensions in a media def
func Test894_multiple_extensions(t *testing.T) {
	mediaDefs := []MediaDef{
		{
			Urn:         "media:ext=jpeg;image",
			MediaType:   "image/jpeg",
			Title:       "JPEG Image",
			ProfileURI:  "https://capdag.com/schema/jpeg",
			Schema:      nil,
			Description: "JPEG image data",
			Validation:  nil,
			Metadata:    nil,
			Extensions:  []string{"jpg", "jpeg"},
		},
	}

	registry := testRegistry(t)
	for _, d := range mediaDefs {
		if err := registry.AddSpec(d.ToStored()); err != nil {
			panic(err)
		}
	}
	resolved := oneDefinition(t)(ResolveMediaUrn("media:ext=jpeg;image", registry))
	assert.Equal(t, []string{"jpg", "jpeg"}, resolved.Extensions)
	assert.Len(t, resolved.Extensions, 2)
}

// TEST616: StoredMediaDef converts to MediaDef preserving every field.
func Test616_stored_media_def_to_media_def(t *testing.T) {
	spec := StoredMediaDef{
		Urn:         "media:document;ext=pdf",
		MediaType:   "application/pdf",
		Title:       "PDF Document",
		ProfileURI:  "https://capdag.com/schema/pdf",
		Description: "PDF document data",
		Extensions:  []string{"pdf"},
	}

	def := spec.ToMediaDef()
	assert.Equal(t, "media:document;ext=pdf", def.Urn)
	assert.Equal(t, "application/pdf", def.MediaType)
	assert.Equal(t, "PDF Document", def.Title)
	assert.Equal(t, "PDF document data", def.Description)
	assert.Equal(t, []string{"pdf"}, def.Extensions)
}

// TEST288: Documentation propagates from MediaDef through ResolveMediaUrn
// into ResolvedMediaDef. Verifies description and documentation remain distinct.
func Test288_media_documentation_propagates_through_resolve(t *testing.T) {
	registry := testRegistry(t)
	body := "## Markdown body\n\nWith `code` and a [link](https://example.com)."
	docUrn := "media:doc-test-1131;enc=utf8"
	spec := MediaDef{
		Urn:           docUrn,
		MediaType:     "text/plain",
		Title:         "Documented",
		Description:   "short desc",
		Documentation: &body,
	}

	for _, d := range []MediaDef{spec} {
		if err := registry.AddSpec(d.ToStored()); err != nil {
			panic(err)
		}
	}

	resolved := oneDefinition(t)(ResolveMediaUrn(docUrn, registry))
	require.NotNil(t, resolved.Documentation,
		"documentation must propagate from MediaDef into ResolvedMediaDef")
	assert.Equal(t, body, *resolved.Documentation)
	// description and documentation must remain distinct fields
	assert.Equal(t, "short desc", resolved.Description)
}

// TEST289: MediaDef serializes documentation only when present and round-trips losslessly. Mirrors TEST1127/1128 for the cap side.
func Test0289_media_def_def_documentation_round_trip(t *testing.T) {
	body := "Body with newline\nand backslash \\"
	withDoc := MediaDef{
		Urn:           "media:rt-test-1132",
		MediaType:     "text/plain",
		Title:         "Round Trip",
		Documentation: &body,
	}
	data, err := json.Marshal(withDoc)
	require.NoError(t, err)
	require.Contains(t, string(data), `"documentation"`)

	var parsed MediaDef
	require.NoError(t, json.Unmarshal(data, &parsed))
	require.NotNil(t, parsed.Documentation)
	assert.Equal(t, body, *parsed.Documentation)

	withoutDoc := MediaDef{
		Urn:       "media:rt-test-1132b",
		MediaType: "text/plain",
		Title:     "No Doc",
	}
	data2, err := json.Marshal(withoutDoc)
	require.NoError(t, err)
	assert.NotContains(t, string(data2), "documentation",
		"documentation must be omitted from MediaDef JSON when nil, got: %s", string(data2))
}

// TEST1133: MediaDef set/clear lifecycle for documentation.
// Setter and clearer must not cross-contaminate the description field.
func Test1133_media_def_def_documentation_lifecycle(t *testing.T) {
	spec := MediaDef{
		Urn:         "media:doc-test-1133",
		MediaType:   "text/plain",
		Title:       "Doc Test",
		Description: "short",
	}
	assert.Nil(t, spec.GetDocumentation())
	assert.Equal(t, "short", spec.Description)

	spec.SetDocumentation("body")
	assert.Equal(t, "body", *spec.GetDocumentation())
	// setter must not touch description
	assert.Equal(t, "short", spec.Description)

	spec.ClearDocumentation()
	assert.Nil(t, spec.GetDocumentation())
	// clearer must not touch description
	assert.Equal(t, "short", spec.Description)
}

// TEST1970: a media def's `dims` survive from the registry body through
// StoredMediaDef to MediaDef and back, in order; a media def built from no dim
// carries no `dims` key; an entry with a key this capdag does not know is
// refused.
func Test1970_media_def_dims_survive_and_refuse_unknown_keys(t *testing.T) {
	body := `{"urn":"media:document;ext=pdf","version":2,"media_type":"application/pdf","title":"PDF Document","documentation":"Only about PDFs.","dims":[{"dim":"file-type","value":"pdf"},{"dim":"medium","value":"document"}],"extensions":["pdf"]}`
	expected := []DimRef{NewDimRef("file-type", "pdf"), NewDimRef("medium", "document")}
	var stored StoredMediaDef
	require.NoError(t, json.Unmarshal([]byte(body), &stored), "a media def with dims parses")
	assert.Equal(t, expected, stored.Dims)
	def := stored.ToMediaDef()
	assert.Equal(t, expected, def.Dims)
	data, err := json.Marshal(def)
	require.NoError(t, err)
	var asMap map[string]any
	require.NoError(t, json.Unmarshal(data, &asMap))
	assert.Equal(t, []any{
		map[string]any{"dim": "file-type", "value": "pdf"},
		map[string]any{"dim": "medium", "value": "document"},
	}, asMap["dims"])
	var back MediaDef
	require.NoError(t, json.Unmarshal(data, &back))
	assert.Equal(t, expected, back.Dims)
	assert.Equal(t, expected, back.ToStored().Dims)

	bare := NewMediaDefWithTitle("media:void", "application/x-void", "", "Void")
	bareData, err := json.Marshal(bare)
	require.NoError(t, err)
	var bareMap map[string]any
	require.NoError(t, json.Unmarshal(bareData, &bareMap))
	_, present := bareMap["dims"]
	assert.False(t, present, "a media def built from no dim carries no dims key: %s", string(bareData))

	extra := strings.Replace(body, `"value":"pdf"}`, `"value":"pdf","title":"PDF"}`, 1)
	err = json.Unmarshal([]byte(extra), &StoredMediaDef{})
	require.Error(t, err, "an unknown dims key is refused")
	assert.Contains(t, err.Error(), "title")
}

// TEST629: Verify profile URL constants all start with capdag.com schema prefix
func Test629_profile_constants_format(t *testing.T) {
	prefix := "https://capdag.com/schema/"
	assert.True(t, len(ProfileStr) > len(prefix) && ProfileStr[:len(prefix)] == prefix,
		"PROFILE_STR must start with %s", prefix)
	assert.True(t, len(ProfileObj) > len(prefix) && ProfileObj[:len(prefix)] == prefix,
		"PROFILE_OBJ must start with %s", prefix)
}

// TEST895/896/897 (cap I/O media def extension regression checks)
// were removed: they queried `NewFabricRegistry()` for hardcoded URN
// lists and asserted each spec carried file extensions. The unified
// FabricRegistry no longer bundles standard specs — it hydrates from
// the publisher's catalogue (or local seeding) on demand. The
// "every-cap-output-URN-has-extensions" invariant belongs to the
// publisher (`fabric/src/fabric.js`), which validates spec contents
// at publish time. Asserting that invariant here against an empty
// registry is a category error.

// TEST7242: A resolved media definition's kind predicates read the marker: !x and ?x are not x
func Test7242_media_def_kind_predicates_read_the_marker(t *testing.T) {
	resolved := func(urn string) *ResolvedMediaDef {
		return &ResolvedMediaDef{SpecID: urn, MediaType: "application/octet-stream", Extensions: []string{}}
	}
	predicates := map[string]func(*ResolvedMediaDef) bool{
		"image":   (*ResolvedMediaDef).IsImage,
		"audio":   (*ResolvedMediaDef).IsAudio,
		"video":   (*ResolvedMediaDef).IsVideo,
		"numeric": (*ResolvedMediaDef).IsNumeric,
		"bool":    (*ResolvedMediaDef).IsBool,
		"record":  (*ResolvedMediaDef).IsRecord,
		"list":    (*ResolvedMediaDef).IsList,
	}
	for marker, predicate := range predicates {
		assert.True(t, predicate(resolved("media:"+marker)), "media:%s", marker)
		assert.False(t, predicate(resolved("media:!"+marker)), "media:!%s", marker)
		assert.False(t, predicate(resolved("media:?"+marker)), "media:?%s", marker)
	}

	// An encoding counts only where the URN guarantees one.
	assert.True(t, resolved("media:enc=utf8").HasEncoding())
	assert.True(t, resolved("media:enc").HasEncoding())
	assert.False(t, resolved("media:?enc").HasEncoding())
	assert.False(t, resolved("media:!enc").HasEncoding())
}

// failingMediaDefSource answers every lookup with a failure to ask: a fetch
// that got no answer, which is not the source's answer that it holds none.
type failingMediaDefSource struct{}

func (failingMediaDefSource) GetMediaDef(urnOrAlias string) (*StoredMediaDef, error) {
	return nil, errors.New("the fetch of " + urnOrAlias + " got no answer")
}

func (s failingMediaDefSource) GetCachedMediaDef(urnOrAlias string) (*StoredMediaDef, error) {
	return s.GetMediaDef(urnOrAlias)
}

// TEST8513: ResolveMediaUrn gives the definition of each shape of a URN's base, in the shapes' order, each carrying its definition's URN; a shape the registry holds no definition of is MediaDefUnresolvable naming the URN and the shape, a definition that could not be asked for is MediaDefUnavailable, and a URN that does not parse is MediaDefMalformed.
func Test8513_resolution_gives_each_shapes_definition(t *testing.T) {
	registry := newTestMediaDefSource()
	for _, def := range []StoredMediaDef{
		{Urn: "media:enc=utf8;text=prose", MediaType: "text/plain", Title: "Prose"},
		{Urn: "media:enc=utf8;text=pip-requirements", MediaType: "text/plain", Title: "Pip Requirements"},
	} {
		require.NoError(t, registry.AddSpec(def))
	}
	const content = "media:enc=utf8;text=prose|pip-requirements;!ext"
	definitions, err := ResolveMediaUrn(content, registry)
	require.NoError(t, err)
	resolved := make([]string, 0, len(definitions))
	for _, definition := range definitions {
		resolved = append(resolved, definition.SpecID)
	}
	assert.Equal(t, []string{"media:enc=utf8;text=pip-requirements", "media:enc=utf8;text=prose"}, resolved)

	const withAbsentShape = "media:enc=utf8;text=prose|absent-kind"
	_, err = ResolveMediaUrn(withAbsentShape, registry)
	var defErr *MediaDefError
	require.ErrorAs(t, err, &defErr)
	assert.Equal(t, MediaDefUnresolvable, defErr.Kind)
	assert.Equal(t, withAbsentShape, defErr.MediaUrn)
	assert.Equal(t, "media:enc=utf8;text=absent-kind", defErr.Shape)
	assert.Contains(t, err.Error(), "'media:enc=utf8;text=absent-kind'")

	_, err = ResolveMediaUrn(content, failingMediaDefSource{})
	require.ErrorAs(t, err, &defErr)
	assert.Equal(t, MediaDefUnavailable, defErr.Kind, "a failure to ask is not an absence")
	assert.Contains(t, err.Error(), "got no answer")

	_, err = ResolveMediaUrn("cap:in=media:void", registry)
	require.ErrorAs(t, err, &defErr)
	assert.Equal(t, MediaDefMalformed, defErr.Kind)
}
