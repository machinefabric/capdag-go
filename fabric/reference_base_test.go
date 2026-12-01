package fabric

// A cap may name a published media type refined by an absence (`!k`) or
// leaving a key open (`?k`): the registry holds the published definition the
// reference resolves to, and the cap keeps its own URN.

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/media"
	"github.com/machinefabric/capdag-go/urn"
)

const (
	referenceJSON     = "media:enc=utf8;fmt=json"
	referenceContent  = "media:enc=utf8;fmt=json;!ext"
	referenceAnyShape = "media:enc=utf8;fmt=json;?list;?record"
)

// TEST7211: a cap whose sides name the published media:enc=utf8;fmt=json
// refined by an absence (!ext) and by open keys (?list;?record) is held: its
// media footprint is that one definition, fetched at the version the manifest
// pins for it, and the cap keeps its URN as written.
func Test7211_ACapNamingAPublishedTypeRefinedByAbsenceIsHeld(t *testing.T) {
	capUrn, err := urn.NewCapUrnFromString(`cap:in="` + referenceContent + `";out="` + referenceAnyShape + `";reference-probe`)
	require.NoError(t, err)
	probe := cap.NewCap(capUrn, "Reference probe", []string{"reference-probe"})
	probe.Version = 1
	stdin := referenceContent
	probe.Args = append(probe.Args, cap.NewCapArg(referenceContent, "input", true, []cap.ArgSource{{Stdin: &stdin}}))
	probe.AddOutput(*cap.NewCapOutput(referenceAnyShape, "output", "out"))

	jsonKey, err := NormalizeMediaURN(referenceJSON)
	require.NoError(t, err)
	referenced, err := collectReferencedMediaURNs(probe)
	require.NoError(t, err)
	assert.Equal(t, []string{jsonKey}, shapesOf(referenced))

	capKey, err := NormalizeCapURN(capUrn.String())
	require.NoError(t, err)
	capBody, err := json.Marshal(probe)
	require.NoError(t, err)
	mediaBody := []byte(`{"urn":"media:enc=utf8;fmt=json","version":1,"title":"JSON","media_type":"application/json"}`)

	var mu sync.Mutex
	requests := map[string]int{}
	var capPath, mediaPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		requests[req.URL.Path]++
		mu.Unlock()
		switch req.URL.Path {
		case capPath:
			_, _ = w.Write(capBody)
		case mediaPath:
			_, _ = w.Write(mediaBody)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	locations := layoutLocations(server.URL)
	capURL, _ := definitionURLAndCachePath("", locations, "caps", capKey, 1)
	mediaURL, _ := definitionURLAndCachePath("", locations, "media", jsonKey, 1)
	capPath, mediaPath = capURL[len(server.URL):], mediaURL[len(server.URL):]

	r := NewForTestWithConfigAndVersion(DefaultConfig().WithAnchor(server.URL), 12)
	manifest := media.EmptyManifest(12)
	manifest.Caps[capKey] = 1
	manifest.Media[jsonKey] = 1
	r.manifest = manifest

	held, err := r.GetCap(capKey)
	require.NoError(t, err)
	content, err := urn.NewMediaUrnFromString(referenceContent)
	require.NoError(t, err)
	anyShape, err := urn.NewMediaUrnFromString(referenceAnyShape)
	require.NoError(t, err)
	assert.Equal(t, content.String(), held.Urn.InSpec())
	assert.Equal(t, anyShape.String(), held.Urn.OutSpec())

	// Each side's type is drawn with the title of the definition it resolves to.
	for _, side := range []string{referenceContent, referenceAnyShape} {
		def, err := r.GetCachedMediaDef(side)
		require.NoError(t, err, side)
		assert.Equal(t, "JSON", def.Title, side)
	}
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 1, requests[mediaPath], "the base definition is fetched once")
	assert.Equal(t, 2, len(requests), "the cap and its one media definition")
}

// shapesOf is the shape of each referenced definition, in order.
func shapesOf(referenced []referencedShape) []string {
	shapes := make([]string, 0, len(referenced))
	for _, r := range referenced {
		shapes = append(shapes, r.shape)
	}
	return shapes
}

const (
	referenceProse           = "media:enc=utf8;text=prose"
	referencePipRequirements = "media:enc=utf8;text=pip-requirements"
	referenceTextContent     = "media:enc=utf8;text=prose|pip-requirements;!ext"
)

// setProbeRegistry serves a cap taking prose or pip requirements content and
// giving JSON, and the prose, pip requirements and JSON definitions; its
// manifest names the cap and the definitions listed. It gives the registry,
// the cap's key, the probe, and the number of requests the server answered.
func setProbeRegistry(t *testing.T, listed ...string) (*FabricRegistry, string, *cap.Cap, func() int) {
	t.Helper()
	capUrn, err := urn.NewCapUrnFromString(`cap:in="` + referenceTextContent + `";out="` + referenceJSON + `";set-probe`)
	require.NoError(t, err)
	probe := cap.NewCap(capUrn, "Set probe", []string{"set-probe"})
	probe.Version = 1
	stdin := referenceTextContent
	probe.Args = append(probe.Args, cap.NewCapArg(referenceTextContent, "input", true, []cap.ArgSource{{Stdin: &stdin}}))
	probe.AddOutput(*cap.NewCapOutput(referenceJSON, "output", "out"))
	capKey, err := NormalizeCapURN(capUrn.String())
	require.NoError(t, err)
	capBody, err := json.Marshal(probe)
	require.NoError(t, err)

	var mu sync.Mutex
	requests := 0
	bodies := map[string][]byte{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		requests++
		body, ok := bodies[req.URL.Path]
		mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	locations := layoutLocations(server.URL)
	capURL, _ := definitionURLAndCachePath("", locations, "caps", capKey, 1)
	bodies[capURL[len(server.URL):]] = capBody
	for urnText, title := range map[string]string{referenceProse: "Prose", referencePipRequirements: "Pip Requirements", referenceJSON: "JSON"} {
		mediaURL, _ := definitionURLAndCachePath("", locations, "media", urnText, 1)
		bodies[mediaURL[len(server.URL):]] = []byte(`{"urn":"` + urnText + `","version":1,"title":"` + title + `","media_type":"text/plain"}`)
	}

	r := NewForTestWithConfigAndVersion(DefaultConfig().WithAnchor(server.URL), 12)
	manifest := media.EmptyManifest(12)
	manifest.Caps[capKey] = 1
	for _, each := range listed {
		key, err := NormalizeMediaURN(each)
		require.NoError(t, err)
		manifest.Media[key] = 1
	}
	r.manifest = manifest
	answered := func() int {
		mu.Lock()
		defer mu.Unlock()
		return requests
	}
	return r, capKey, probe, answered
}

// TEST7350: a cap naming a set of values (prose or pip requirements content)
// is held with the definition of each shape of its base: the registry fetches
// the prose and the pip requirements definitions, each once, and the cap keeps
// its URN as written.
func Test7350_ACapNamingASetOfValuesIsHeldWithEachShape(t *testing.T) {
	r, capKey, probe, answered := setProbeRegistry(t, referenceProse, referencePipRequirements, referenceJSON)
	referenced, err := collectReferencedMediaURNs(probe)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{referencePipRequirements, referenceProse, referenceJSON}, shapesOf(referenced))

	held, err := r.GetCap(capKey)
	require.NoError(t, err)
	content, err := urn.NewMediaUrnFromString(referenceTextContent)
	require.NoError(t, err)
	assert.Equal(t, content.String(), held.Urn.InSpec())
	for urnText, title := range map[string]string{referenceProse: "Prose", referencePipRequirements: "Pip Requirements"} {
		def, err := r.GetCachedMediaDef(urnText)
		require.NoError(t, err, urnText)
		assert.Equal(t, title, def.Title, urnText)
	}
	assert.Equal(t, 4, answered(), "the cap and its three media definitions, each once")
}

// TEST7351: a manifest holding the prose definition and not the pip
// requirements one refuses a cap naming both, naming the shape it lacks.
func Test7351_AShapeTheManifestLacksIsRefusedByName(t *testing.T) {
	r, capKey, _, _ := setProbeRegistry(t, referenceProse, referenceJSON)
	_, err := r.GetCap(capKey)
	require.Error(t, err)
	assert.Equal(t, ErrNotFound, kindOf(err))
	content, perr := urn.NewMediaUrnFromString(referenceTextContent)
	require.NoError(t, perr)
	assert.EqualError(t, err,
		"cap '"+capKey+"' references media URN '"+content.String()+"', whose shape '"+referencePipRequirements+"' is not in manifest v12")
	_, err = r.GetCachedCap(capKey)
	require.Error(t, err, "the cap is not held")
}

// TEST8511: a media URN naming a set of values resolves, from the cache, to the definition of each shape of its base, in the shapes' order, and is titled by each joined with " or ", as the publisher titles a cap side; a URN naming one kind is titled by its one definition, and a URN with a shape the registry holds no definition of has no title.
func Test8511_ASetOfValuesIsTitledByEachShape(t *testing.T) {
	r, capKey, _, _ := setProbeRegistry(t, referenceProse, referencePipRequirements, referenceJSON)
	_, err := r.GetCap(capKey)
	require.NoError(t, err)
	defs, err := r.GetCachedShapeDefs(referenceTextContent)
	require.NoError(t, err)
	urns := make([]string, 0, len(defs))
	for _, def := range defs {
		urns = append(urns, def.Urn)
	}
	assert.Equal(t, []string{referencePipRequirements, referenceProse}, urns)
	title, err := r.GetCachedMediaTitle(referenceTextContent)
	require.NoError(t, err)
	assert.Equal(t, "Pip Requirements or Prose", title)
	title, err = r.GetCachedMediaTitle(referenceProse)
	require.NoError(t, err)
	assert.Equal(t, "Prose", title)
	_, err = r.GetCachedMediaTitle("media:enc=utf8;text=prose|absent-kind")
	assert.Error(t, err, "a shape with no definition has no title")
}
