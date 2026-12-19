package input_resolver

// The file media types a file's extension names, from the whole manifest, and
// what a file is.
//
// A registry fixture serves, at its `definition` location, every media
// definition of fabric manifest 17 that carries the `ext=` file-type tag, and
// the JSON records that list an extension without one, as published
// (testdata/fabric17_file_media.json). The registry's manifest names them all;
// what its cache holds is up to each test.

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/machinefabric/capdag-go/fabric"
	"github.com/machinefabric/capdag-go/media"
	"github.com/machinefabric/capdag-go/urn"
)

//go:embed testdata/fabric17_file_media.json
var fileMediaFixture []byte

const fileMediaManifestVersion = 17

// fixtureDefinition is one definition of the fixture: as parsed, and its body
// as published.
type fixtureDefinition struct {
	def  media.StoredMediaDef
	body json.RawMessage
}

func fixtureDefinitions(t *testing.T) map[string]fixtureDefinition {
	t.Helper()
	var fixture struct {
		Definitions map[string]json.RawMessage `json:"definitions"`
	}
	require.NoError(t, json.Unmarshal(fileMediaFixture, &fixture), "the fixture parses")
	defs := make(map[string]fixtureDefinition, len(fixture.Definitions))
	for key, body := range fixture.Definitions {
		var def media.StoredMediaDef
		require.NoError(t, json.Unmarshal(body, &def), "the fixture's %s parses", key)
		defs[key] = fixtureDefinition{def: def, body: body}
	}
	return defs
}

func isFileType(t *testing.T, mediaURN string) bool {
	t.Helper()
	u, err := urn.NewMediaUrnFromString(mediaURN)
	require.NoError(t, err)
	return u.HasTag("ext")
}

// serveFixture is the fixture registry: it serves
// `/media/<sha256 of URN>/<defver>.json` for every definition, 404 for
// anything else, and counts what it served.
func serveFixture(t *testing.T, defs map[string]fixtureDefinition) (string, *atomic.Int64) {
	t.Helper()
	bodies := make(map[string][]byte, len(defs))
	for key, d := range defs {
		bodies[fmt.Sprintf("/media/%x/%d.json", sha256.Sum256([]byte(key)), d.def.Version)] = d.body
	}
	served := &atomic.Int64{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, ok := bodies[req.URL.Path]
		if !ok {
			http.NotFound(w, req)
			return
		}
		served.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	return server.URL, served
}

// fixtureRegistry is a registry pinned at manifest 17 whose manifest names
// every fixture definition, fetching from anchor; the definitions in cached
// are in its cache already.
func fixtureRegistry(t *testing.T, anchor string, cached ...string) *fabric.FabricRegistry {
	t.Helper()
	registry := fabric.NewForTestWithConfigAndVersion(fabric.DefaultConfig().WithAnchor(anchor), fileMediaManifestVersion)
	for key, d := range fixtureDefinitions(t) {
		if slices.Contains(cached, key) {
			if err := registry.AddSpec(d.def); err != nil {
				panic(err)
			}
		} else {
			registry.PinMediaDefForTest(key, d.def.Version)
		}
	}
	return registry
}

func fileMediaURNs(t *testing.T, registry *fabric.FabricRegistry, extension string) []string {
	t.Helper()
	defs, err := registry.FileMediaForExtension(extension)
	require.NoError(t, err, ".%s", extension)
	urns := make([]string, 0, len(defs))
	for _, def := range defs {
		urns = append(urns, def.Urn)
	}
	return urns
}

// TEST7177: on a cold cache, a file's extension names every file media type
// the manifest declares for it, fetched from the registry: .csv and .yaml are
// known although nothing has cached them, and the content-only JSON records a
// machine has cached (a model download result) are no file types
func Test7177_ExtensionsNameTheManifestsFileTypesOnAColdCache(t *testing.T) {
	defs := fixtureDefinitions(t)
	anchor, served := serveFixture(t, defs)
	registry := fixtureRegistry(t, anchor, "media:download-result;enc=utf8;fmt=json;record")

	assert.Equal(t, []string{"media:enc=utf8;ext=csv;fmt=csv;list;record"}, fileMediaURNs(t, registry, "csv"))
	yaml := []string{
		"media:enc=utf8;ext=yaml;fmt=yaml",
		"media:enc=utf8;ext=yaml;fmt=yaml;list",
		"media:enc=utf8;ext=yaml;fmt=yaml;list;record",
		"media:enc=utf8;ext=yaml;fmt=yaml;record",
	}
	assert.Equal(t, yaml, fileMediaURNs(t, registry, "yaml"))
	assert.Equal(t, yaml, fileMediaURNs(t, registry, "YML"))
	assert.Equal(t, []string{
		"media:enc=utf8;ext=json;fmt=json",
		"media:enc=utf8;ext=json;fmt=json;json-schema;record",
		"media:enc=utf8;ext=json;fmt=json;list",
		"media:enc=utf8;ext=json;fmt=json;list;record",
		"media:enc=utf8;ext=json;fmt=json;record",
	}, fileMediaURNs(t, registry, "json"))
	assert.Equal(t, []string{
		"media:enc=utf8;ext=txt;text=pip-requirements",
		"media:enc=utf8;ext=txt;text=prose",
	}, fileMediaURNs(t, registry, "txt"))
	assert.Equal(t, []string{"media:code;enc=utf8;ext=typescript;typescript", "media:ext=ts;video"}, fileMediaURNs(t, registry, "ts"))
	assert.Equal(t, []string{"media:document;ext=keynote", "media:enc=utf8;ext=pem"}, fileMediaURNs(t, registry, "key"))

	fileTypes := 0
	for key := range defs {
		if isFileType(t, key) {
			fileTypes++
		}
	}
	assert.Equal(t, 202, fileTypes, "manifest 17 has 202 file media types")
	assert.Equal(t, int64(fileTypes), served.Load(), "every file media type is fetched once, and nothing else")
}

// TEST7178: the file media types load only when a file's type is first asked,
// once: making the registry and reading other definitions fetches none of
// them, and a second question fetches nothing more
func Test7178_FileMediaTypesLoadLazilyAndOnce(t *testing.T) {
	anchor, served := serveFixture(t, fixtureDefinitions(t))
	registry := fixtureRegistry(t, anchor)

	_, err := registry.GetMediaDef("media:enc=utf8;fmt=json;model-list;record")
	require.NoError(t, err)
	assert.Equal(t, int64(1), served.Load(), "only the definition asked for is fetched")

	fileMediaURNs(t, registry, "pdf")
	afterFirst := served.Load()
	assert.Equal(t, int64(1+202), afterFirst)
	fileMediaURNs(t, registry, "csv")
	fileMediaURNs(t, registry, "md")
	assert.Equal(t, afterFirst, served.Load(), "the index is loaded once")
}

// TEST7179: file media types already cached are not fetched again
func Test7179_CachedFileMediaTypesAreNotFetched(t *testing.T) {
	defs := fixtureDefinitions(t)
	anchor, served := serveFixture(t, defs)
	all := make([]string, 0, len(defs))
	for key := range defs {
		all = append(all, key)
	}
	registry := fixtureRegistry(t, anchor, all...)

	assert.Equal(t, []string{"media:enc=utf8;ext=csv;fmt=csv;list;record"}, fileMediaURNs(t, registry, "csv"))
	assert.Equal(t, int64(0), served.Load())
}

// TEST7180: offline with a cold cache, a file's type cannot be told: the
// question fails, naming every file media type it could not load and why, and
// never answers from the part of the fabric that is cached
func Test7180_OfflineOnAColdCacheFailsNamingWhatItCouldNotLoad(t *testing.T) {
	anchor, served := serveFixture(t, fixtureDefinitions(t))
	registry := fixtureRegistry(t, anchor, "media:enc=utf8;ext=txt;text=prose", "media:document;ext=pdf")
	registry.SetOffline(true)

	_, err := registry.FileMediaForExtension("txt")
	require.Error(t, err)
	var registryErr *fabric.Error
	require.True(t, errors.As(err, &registryErr), "%v", err)
	assert.Equal(t, fabric.ErrFileTypes, registryErr.Kind, "%v", err)
	message := err.Error()
	assert.True(t, strings.HasPrefix(message, "200 of the 202 file media types of manifest v17 could not be loaded"), message)
	assert.Contains(t, message, "media:enc=utf8;ext=csv;fmt=csv;list;record: network access blocked while offline")
	assert.NotContains(t, message, "media:enc=utf8;ext=txt;text=prose:", "a cached type is not reported")
	assert.Equal(t, int64(0), served.Load())

	registry.SetOffline(false)
	assert.Equal(t, []string{"media:enc=utf8;ext=csv;fmt=csv;list;record"}, fileMediaURNs(t, registry, "csv"))
}

// ---------------------------------------------------------------------------
// What a file is
// ---------------------------------------------------------------------------

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	return path
}

// warmMachineRegistry is a registry over the fixture whose cache holds what a
// machine that has run a model download holds.
func warmMachineRegistry(t *testing.T) *fabric.FabricRegistry {
	t.Helper()
	anchor, _ := serveFixture(t, fixtureDefinitions(t))
	return fixtureRegistry(t, anchor, "media:download-result;enc=utf8;fmt=json;record")
}

func detectWithoutAdapters(path string, registry *fabric.FabricRegistry) (*FileMedia, error) {
	return DetectFileMedia(context.Background(), path, registry, NoAdapters{}, NoInvoker{}, NewValueAdapterRegistry())
}

// noAdapterTable is one file of each common kind, its content, and the one kind
// a host with no cartridge to ask takes it as.
var noAdapterTable = []struct{ name, content, expected string }{
	{"notes.txt", "A line of text.\n", "media:enc=utf8;ext=txt;text=prose"},
	{"requirements.txt", "requests>=2.31\nflask==3.0  # web\n", "media:enc=utf8;ext=txt;text=pip-requirements"},
	{"people.csv", "name,age\nann,30\n", "media:enc=utf8;ext=csv;fmt=csv;list;record"},
	{"rows.tsv", "name\tage\nann\t30\n", "media:enc=utf8;ext=tsv;fmt=tsv;list;record"},
	{"config.toml", "a = 1\n", "media:enc=utf8;ext=toml"},
	{"README.md", "# Title\n", "media:enc=utf8;ext=md;text=prose"},
	{"run.log", "started\n", "media:enc=utf8;ext=log;text=prose"},
	{"page.html", "<html></html>", "media:enc=utf8;ext=html"},
	{"notebook.ipynb", "{\"cells\": []}", "media:enc=utf8;ext=jupyter;record"},
	{"report.pdf", "%PDF-1.4\n", "media:document;ext=pdf"},
	{"letter.docx", "PK", "media:document;ext=docx"},
	{"sheet.xlsx", "PK", "media:document;ext=xlsx"},
	{"photo.png", "\u0089PNG", "media:ext=png;image"},
	{"photo.jpg", "ÿØ", "media:ext=jpeg;image"},
	{"song.mp3", "ID3", "media:audio;ext=mp3"},
	{"clip.mp4", "ftyp", "media:ext=mp4;video"},
	{"bundle.zip", "PK", "media:archive;ext=zip"},
	{"app.ts", "const answer: number = 42;\n", "media:code;enc=utf8;ext=typescript;typescript"},
	{"server.key", "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----\n", "media:enc=utf8;ext=pem"},
	{"talk.key", "PK", "media:document;ext=keynote"},
}

// refusedWithoutAdapters is files whose kinds only the data cartridge tells
// apart, and the first two kinds a host with no cartridge to ask refuses them
// naming.
var refusedWithoutAdapters = []struct{ name, content, first, second string }{
	{"a.json", "{\"name\": \"ann\"}", "media:enc=utf8;ext=json;fmt=json", "media:enc=utf8;ext=json;fmt=json;json-schema;record"},
	{"config.yaml", "name: ann\n", "media:enc=utf8;ext=yaml;fmt=yaml", "media:enc=utf8;ext=yaml;fmt=yaml;list"},
	{"events.jsonl", "{\"a\":1}\n", "media:enc=utf8;ext=ndjson;fmt=ndjson", "media:enc=utf8;ext=ndjson;fmt=ndjson;list"},
	{"data.xml", "<a><b/></a>", "media:enc=utf8;ext=xml;fmt=xml", "media:enc=utf8;ext=xml;fmt=xml;list"},
}

// TEST7181: with no cartridge to ask (the capdag CLI, a host before its
// cartridges attach), a file is the one kind its content leaves standing: a
// .txt is prose unless its lines are pip requirements; a .ts is TypeScript
// unless its bytes are transport-stream packets; a .key is a Keynote document
// unless it opens as PEM. The shapes of JSON, YAML, NDJSON and XML are kinds no
// file is two of, which only the data cartridge tells apart, so without it such
// a file is refused, naming the first two of them
func Test7181_CommonExtensionsAreTheirFileTypesWithoutAdapters(t *testing.T) {
	registry := warmMachineRegistry(t)
	dir := t.TempDir()
	var wrong []string
	for _, row := range noAdapterTable {
		path := writeFile(t, dir, row.name, row.content)
		var got string
		found, err := detectWithoutAdapters(path, registry)
		if err != nil {
			got = "error: " + err.Error()
		} else {
			got = found.Primary()
		}
		if got != row.expected {
			wrong = append(wrong, fmt.Sprintf("%s: %s, expected %s", row.name, got, row.expected))
		}
	}
	assert.Empty(t, wrong, "wrongly identified:\n  %s", strings.Join(wrong, "\n  "))

	packet := make([]byte, 188)
	packet[0] = 0x47
	stream := writeFile(t, dir, "broadcast.ts", string(packet)+string(packet))
	found, err := detectWithoutAdapters(stream, registry)
	require.NoError(t, err)
	assert.Equal(t, "media:ext=ts;video", found.Primary())

	var resolverErr *InputResolverError
	for _, row := range refusedWithoutAdapters {
		path := writeFile(t, dir, row.name, row.content)
		_, err := detectWithoutAdapters(path, registry)
		require.True(t, errors.As(err, &resolverErr), "%s: %v", row.name, err)
		assert.Equal(t, InputErrTwoKinds, resolverErr.Kind, "%s: %v", row.name, err)
		assert.Equal(t, []any{path, row.first, row.second, false},
			[]any{resolverErr.Path, resolverErr.First, resolverErr.Second, resolverErr.Proven}, row.name)
	}

	unknown := writeFile(t, dir, "thing.zzzz", "x")
	_, err = detectWithoutAdapters(unknown, registry)
	require.True(t, errors.As(err, &resolverErr), "%v", err)
	assert.Equal(t, InputErrUnknownExtension, resolverErr.Kind, "%v", err)
	assert.Equal(t, "zzzz", resolverErr.Extension)

	bare := writeFile(t, dir, "Makefile", "all:\n")
	_, err = detectWithoutAdapters(bare, registry)
	require.True(t, errors.As(err, &resolverErr), "%v", err)
	assert.Equal(t, InputErrNoExtension, resolverErr.Kind, "%v", err)
}

// bundledAdapters is the one kind the data cartridge claims each file of
// TEST7182 is (its adapter's answer for that content).
type bundledAdapters struct {
	t *testing.T
}

func (b bundledAdapters) InvokeAdapterSelection(_ context.Context, cartridgeID, filePath string) ([]string, error) {
	name := filepath.Base(filePath)
	claims := map[string]string{
		"record.json": "media:enc=utf8;ext=json;fmt=json;record",
		"rows.json":   "media:enc=utf8;ext=json;fmt=json;list;record",
		"schema.json": "media:enc=utf8;ext=json;fmt=json;json-schema;record",
	}
	if claim, ok := claims[name]; ok && cartridgeID == "datacartridge" {
		return []string{claim}, nil
	}
	b.t.Errorf("%s was not expected to be asked about %s", cartridgeID, name)
	return nil, fmt.Errorf("%s was not expected to be asked about %s", cartridgeID, name)
}

// bundledAdapterRegistry is the adapter URNs the data cartridge declares.
func bundledAdapterRegistry(t *testing.T, registry *fabric.FabricRegistry) *MediaAdapterRegistry {
	t.Helper()
	adapters := NewMediaAdapterRegistry(registry)
	require.NoError(t, adapters.RegisterCapGroup("data-formats", []string{
		"media:enc=utf8;fmt=json",
		"media:enc=utf8;fmt=ndjson",
		"media:enc=utf8;fmt=yaml",
		"media:ext=xml",
	}, "datacartridge"))
	return adapters
}

// TEST7182: with the bundled cartridges' adapters (a desktop client), what a
// cartridge claims proves the one kind a file is: a JSON object is a JSON
// record, an array of objects a list of records, an object naming "$schema" a
// JSON Schema document; no cartridge is asked about a .csv or a .txt, and a
// .txt is prose or pip requirements by its own content
func Test7182_CartridgeClaimsProveRefinements(t *testing.T) {
	registry := warmMachineRegistry(t)
	adapters := bundledAdapterRegistry(t, registry)
	dir := t.TempDir()
	detect := func(path string) *FileMedia {
		found, err := DetectFileMedia(context.Background(), path, registry, adapters, bundledAdapters{t: t}, NewValueAdapterRegistry())
		require.NoError(t, err, path)
		return found
	}

	found := detect(writeFile(t, dir, "record.json", "{\"name\": \"ann\"}"))
	assert.Equal(t, []string{"media:enc=utf8;ext=json;fmt=json;record"}, found.Media)

	found = detect(writeFile(t, dir, "rows.json", "[{\"name\": \"ann\"}]"))
	assert.Equal(t, []string{"media:enc=utf8;ext=json;fmt=json;list;record"}, found.Media)

	found = detect(writeFile(t, dir, "schema.json", "{\"$schema\": \"https://json-schema.org/draft/2020-12/schema\"}"))
	assert.Equal(t, []string{"media:enc=utf8;ext=json;fmt=json;json-schema;record"}, found.Media)

	found = detect(writeFile(t, dir, "people.csv", "name\nann\n"))
	assert.Equal(t, []string{"media:enc=utf8;ext=csv;fmt=csv;list;record"}, found.Media)

	found = detect(writeFile(t, dir, "notes.txt", "A line of text.\n"))
	assert.Equal(t, []string{"media:enc=utf8;ext=txt;text=prose"}, found.Media)

	found = detect(writeFile(t, dir, "requirements.txt", "numpy>=1.26\n"))
	assert.Equal(t, []string{"media:enc=utf8;ext=txt;text=pip-requirements"}, found.Media)
}

// TEST7183: from its name alone, before its content is read, a file may be any
// kind its extension names, and every one is listed: a .json may be any of
// JSON's shapes, a .txt prose or pip requirements
func Test7183_AFilesMediaByNameAloneIsEveryKindItsExtensionNames(t *testing.T) {
	registry := warmMachineRegistry(t)

	jsonMedia, err := ExtensionMedia("json", registry)
	require.NoError(t, err)
	assert.Equal(t, []string{
		"media:enc=utf8;ext=json;fmt=json",
		"media:enc=utf8;ext=json;fmt=json;json-schema;record",
		"media:enc=utf8;ext=json;fmt=json;list",
		"media:enc=utf8;ext=json;fmt=json;list;record",
		"media:enc=utf8;ext=json;fmt=json;record",
	}, jsonMedia)

	txt, err := ExtensionMedia("TXT", registry)
	require.NoError(t, err)
	assert.Equal(t, []string{"media:enc=utf8;ext=txt;text=pip-requirements", "media:enc=utf8;ext=txt;text=prose"}, txt)

	ts, err := ExtensionMedia("ts", registry)
	require.NoError(t, err)
	assert.Equal(t, []string{"media:code;enc=utf8;ext=typescript;typescript", "media:ext=ts;video"}, ts)

	_, err = ExtensionMedia("zzzz", registry)
	var resolverErr *InputResolverError
	require.True(t, errors.As(err, &resolverErr), "%v", err)
	assert.Equal(t, InputErrUnknownExtension, resolverErr.Kind, "%v", err)
}

// TEST7184: a refinement whose declared validation rules the content meets
// stands without a cartridge; one whose rules it fails falls; a definition
// with an invalid pattern is an error naming it
func Test7184_ValidationRulesProveOrDisproveARefinement(t *testing.T) {
	definition := func(body string) media.StoredMediaDef {
		var def media.StoredMediaDef
		require.NoError(t, json.Unmarshal([]byte(body), &def))
		return def
	}
	script := func(mediaURN, pattern string) media.StoredMediaDef {
		body, err := json.Marshal(map[string]any{
			"urn": mediaURN, "version": 1, "media_type": "text/plain", "title": "t", "extensions": []string{"txt"},
			"validation": map[string]any{"pattern": pattern},
		})
		require.NoError(t, err)
		return definition(string(body))
	}
	base := definition(`{"urn": "media:enc=utf8;ext=txt;text=prose", "version": 1, "media_type": "text/plain",
		"title": "Prose", "extensions": ["txt"]}`)

	registry := fabric.NewForTest()
	if err := registry.AddSpec(base); err != nil {
		panic(err)
	}
	if err := registry.AddSpec(script("media:enc=utf8;ext=txt;shebang;text=prose", "^#!")); err != nil {
		panic(err)
	}
	dir := t.TempDir()
	mediaOf := func(name, content string) []string {
		found, err := detectWithoutAdapters(writeFile(t, dir, name, content), registry)
		require.NoError(t, err, name)
		return found.Media
	}
	assert.Equal(t, []string{"media:enc=utf8;ext=txt;shebang;text=prose"}, mediaOf("run.txt", "#!/bin/sh\n"))
	assert.Equal(t, []string{"media:enc=utf8;ext=txt;text=prose"}, mediaOf("prose.txt", "hello\n"))

	broken := fabric.NewForTest()
	if err := broken.AddSpec(script("media:broken;enc=utf8;ext=txt;text=prose", "((")); err != nil {
		panic(err)
	}
	_, err := detectWithoutAdapters(writeFile(t, dir, "x.txt", "x"), broken)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "media:broken;enc=utf8;ext=txt;text=prose")
}

// refinesAnyText refines any text it is given, empty text included.
type refinesAnyText struct{}

func (refinesAnyText) Name() string { return "RefinesAnyText" }

func (refinesAnyText) Refine(baseMediaUrn, _ string) *ValueAdapterResult {
	return &ValueAdapterResult{MediaUrn: baseMediaUrn + ";refined"}
}

// TEST1984: Content that is not UTF-8 holds no text, so settle asks no value
// adapter of it and keeps the survivor as it stands; UTF-8 content is refined.
func Test1984_SettleAsksNoValueAdapterOfBinaryContent(t *testing.T) {
	adapters := NewValueAdapterRegistry()
	adapters.Register("media:", refinesAnyText{})
	survivor, err := urn.NewMediaUrnFromString("media:enc=utf8;fmt=json")
	if err != nil {
		t.Fatal(err)
	}

	binary, err := settle([]*urn.MediaUrn{survivor}, adapters, wholeContent([]byte{0xff, 0xfe, 0x00}))
	if err != nil {
		t.Fatal(err)
	}
	if len(binary) != 1 || binary[0] != survivor.String() {
		t.Fatalf("binary content must keep the survivor unrefined, got %v", binary)
	}

	text, err := settle([]*urn.MediaUrn{survivor}, adapters, wholeContent([]byte("x")))
	if err != nil {
		t.Fatal(err)
	}
	refined, err := urn.NewMediaUrnFromString("media:enc=utf8;fmt=json;refined")
	if err != nil {
		t.Fatal(err)
	}
	if len(text) != 1 || text[0] != refined.String() {
		t.Fatalf("UTF-8 content must be refined to %s, got %v", refined, text)
	}
}

// txtInspectors are cartridges asked what a .txt is: prosecartridge claims
// prose, and brokencartridge fails, as a cartridge that could not be started
// or whose answer was an error does.
type txtInspectors struct{ t *testing.T }

func (i txtInspectors) InvokeAdapterSelection(_ context.Context, cartridgeID, filePath string) ([]string, error) {
	switch cartridgeID {
	case "prosecartridge":
		return []string{"media:enc=utf8;ext=txt;text=prose"}, nil
	case "brokencartridge":
		return nil, InspectionFailedError(filePath, "it ended while starting")
	}
	i.t.Fatalf("%s was not expected to be asked", cartridgeID)
	return nil, nil
}

// TEST1716: a file whose owning cartridge fails is not inspected: a .txt
// whose lines match pip requirements' pattern, owned by a cartridge that
// fails, is refused naming the cartridge and why, and is neither prose nor
// pip requirements
func Test1716_AFileWhoseInspectorFailsIsNotInspected(t *testing.T) {
	registry := warmMachineRegistry(t)
	adapters := NewMediaAdapterRegistry(registry)
	require.NoError(t, adapters.RegisterCapGroup("txt", []string{"media:enc=utf8;ext=txt"}, "brokencartridge"))
	path := writeFile(t, t.TempDir(), "requirements.txt", "numpy>=1.26\n")
	found, err := DetectFileMedia(context.Background(), path, registry, adapters, txtInspectors{t: t}, NewValueAdapterRegistry())
	require.Nil(t, found, "a file its inspector could not judge is not detected")
	var refused *InputResolverError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, InputErrNotInspected, refused.Kind, "%v", err)
	assert.Equal(t, []InspectionFailure{{Cartridge: "brokencartridge", Reason: "it ended while starting"}}, refused.Failures)
	assert.Equal(t, path+" could not be inspected: the cartridge 'brokencartridge' failed: it ended while starting", err.Error())
}

// TEST1717: of two cartridges owning a file's candidates, one failing leaves
// the file not inspected, naming that one only, and the other's claim decides
// nothing
func Test1717_OneFailingOwnerOfTwoLeavesTheFileNotInspected(t *testing.T) {
	registry := warmMachineRegistry(t)
	adapters := NewMediaAdapterRegistry(registry)
	require.NoError(t, adapters.RegisterCapGroup("prose", []string{"media:enc=utf8;ext=txt;text=prose"}, "prosecartridge"))
	require.NoError(t, adapters.RegisterCapGroup("pip", []string{"media:enc=utf8;ext=txt;text=pip-requirements"}, "brokencartridge"))
	path := writeFile(t, t.TempDir(), "notes.txt", "A line of text.\n")
	found, err := DetectFileMedia(context.Background(), path, registry, adapters, txtInspectors{t: t}, NewValueAdapterRegistry())
	require.Nil(t, found, "prose's claim does not decide a file another owner could not judge")
	var refused *InputResolverError
	require.ErrorAs(t, err, &refused)
	require.Equal(t, InputErrNotInspected, refused.Kind, "%v", err)
	named := make([]string, 0, len(refused.Failures))
	for _, failure := range refused.Failures {
		named = append(named, failure.Cartridge)
	}
	assert.Equal(t, []string{"brokencartridge"}, named, "only the cartridge that failed is named")
}
