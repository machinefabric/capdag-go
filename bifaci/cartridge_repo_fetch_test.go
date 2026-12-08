package bifaci

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// chartedRegistryServing serves a cartridges registry at <server>/cartridges:
// its charter, and at the location the charter names — a path no URL
// convention would put it at — whatever manifest answers.
func chartedRegistryServing(t *testing.T, manifest func(anchor string, w http.ResponseWriter)) (*httptest.Server, string, string) {
	t.Helper()
	var anchor string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		charter := cartridgesCharter(anchor, testCartridgesSlug)
		charter.Locations["manifest"] = anchor + "/catalogue/r{registry_version}.json"
		*charter.Fabric = "https://fabric.test"
		f := fetched(t, charter)
		switch r.URL.Path {
		case "/cartridges/" + CharterFile:
			_, _ = w.Write(f.Body)
		case "/cartridges/" + CharterSigFile:
			_, _ = w.Write(f.Signature)
		case fmt.Sprintf("/cartridges/catalogue/r%d.json", CartridgeRegistryVersion):
			manifest(anchor, w)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	anchor = server.URL + "/cartridges"
	return server, anchor, fmt.Sprintf("%s/catalogue/r%d.json", anchor, CartridgeRegistryVersion)
}

// chartedRegistryServer serves a registry whose manifest lists one
// cartridge; edit adjusts the manifest before it is served.
func chartedRegistryServer(t *testing.T, edit func(anchor string, m *CartridgeRegistry)) (*httptest.Server, string) {
	t.Helper()
	server, anchor, _ := chartedRegistryServing(t, func(anchor string, w http.ResponseWriter) {
		manifest := makeTestRegistry("foo", buildRegistryEntryNamed("Foo", "1.0.0", "foo-1.0.0.pkg", buildIdentityCapGroup()))
		manifest.RegistryURL = anchor
		edit(anchor, &manifest)
		body, err := json.Marshal(manifest)
		require.NoError(t, err)
		_, _ = w.Write(body)
	})
	return server, anchor
}

// syncedFrom fetches the registry at anchor from server, and syncs it.
func syncedFrom(server *httptest.Server, anchor string) (*CartridgeRepo, *CartridgeRegistryResponse, error, error) {
	repo := NewCartridgeRepo(3600)
	repo.httpClient = server.Client()
	response, fetchErr := repo.fetchRegistry(anchor)
	return repo, response, fetchErr, repo.SyncRepos([]string{anchor})
}

// TEST23642: a registry whose manifest is missing (404) is an error naming
// the manifest's URL and the status — never a registry with no cartridges,
// which would tell a user that nothing provides caps the registry does.
func Test23642_a_missing_manifest_is_an_error_naming_its_url(t *testing.T) {
	server, anchor, manifestURL := chartedRegistryServing(t, func(_ string, w http.ResponseWriter) {
		w.WriteHeader(http.StatusNotFound)
	})
	repo, response, fetchErr, syncErr := syncedFrom(server, anchor)
	assert.Nil(t, response, "a missing manifest is not an empty registry")
	var repoErr *CartridgeRepoError
	require.True(t, errors.As(fetchErr, &repoErr), "%v", fetchErr)
	assert.Equal(t, "StatusError", repoErr.Kind)
	assert.Contains(t, repoErr.Message, manifestURL)
	assert.Contains(t, repoErr.Message, "HTTP 404")
	require.Error(t, syncErr, "the sync fails")
	assert.Contains(t, syncErr.Error(), anchor)
	assert.Contains(t, syncErr.Error(), manifestURL)
	assert.Empty(t, repo.GetAllCartridges())
}

// TEST23643: a manifest answered with any other HTTP error is an error
// naming the manifest's URL and that status.
func Test23643_a_manifest_answered_with_an_http_error_is_an_error_naming_its_url(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusInternalServerError, http.StatusServiceUnavailable} {
		server, anchor, manifestURL := chartedRegistryServing(t, func(_ string, w http.ResponseWriter) {
			w.WriteHeader(status)
		})
		_, _, fetchErr, syncErr := syncedFrom(server, anchor)
		var repoErr *CartridgeRepoError
		require.True(t, errors.As(fetchErr, &repoErr), "%d: %v", status, fetchErr)
		assert.Equal(t, "StatusError", repoErr.Kind)
		assert.Contains(t, repoErr.Message, fmt.Sprintf("%s answered HTTP %d", manifestURL, status))
		require.Error(t, syncErr, "%d: the sync fails", status)
		assert.Contains(t, syncErr.Error(), anchor)
	}
}

// TEST23644: a manifest that cannot be read — not JSON, JSON that is not a
// registry, or a registry of another schema — is an error naming the
// manifest's URL and what was wrong with it.
func Test23644_an_unreadable_manifest_is_an_error_naming_its_url(t *testing.T) {
	otherSchema := func(anchor string) []byte {
		manifest := makeTestRegistryChannels(nil, nil)
		manifest.RegistryURL = anchor
		manifest.SchemaVersion = "1.0"
		body, err := json.Marshal(manifest)
		require.NoError(t, err)
		return body
	}
	for _, c := range []struct {
		what  string
		body  func(anchor string) []byte
		cause string
	}{
		{"not JSON", func(string) []byte { return []byte("<html>not found</html>") }, "did not parse"},
		{"not a registry", func(string) []byte { return []byte(`{"cartridges": []}`) }, "declares registryUrl=''"},
		{"another schema", otherSchema, "schema version: 1.0"},
	} {
		server, anchor, manifestURL := chartedRegistryServing(t, func(anchor string, w http.ResponseWriter) {
			_, _ = w.Write(c.body(anchor))
		})
		_, response, fetchErr, syncErr := syncedFrom(server, anchor)
		assert.Nil(t, response, "%s: an unreadable manifest is not an empty registry", c.what)
		var repoErr *CartridgeRepoError
		require.True(t, errors.As(fetchErr, &repoErr), "%s: %v", c.what, fetchErr)
		assert.Equal(t, "ParseError", repoErr.Kind, "%s: %v", c.what, fetchErr)
		assert.Contains(t, repoErr.Message, manifestURL, c.what)
		assert.Contains(t, repoErr.Message, c.cause, c.what)
		require.Error(t, syncErr, "%s: the sync fails", c.what)
	}
}

// TEST23645: a manifest that lists no cartridges reads as a registry with
// none — an ordinary empty result.
func Test23645_a_manifest_listing_no_cartridges_reads_as_empty(t *testing.T) {
	server, anchor, _ := chartedRegistryServing(t, func(anchor string, w http.ResponseWriter) {
		manifest := makeTestRegistryChannels(nil, nil)
		manifest.RegistryURL = anchor
		body, err := json.Marshal(manifest)
		require.NoError(t, err)
		_, _ = w.Write(body)
	})
	repo, response, fetchErr, syncErr := syncedFrom(server, anchor)
	require.NoError(t, fetchErr)
	assert.Empty(t, response.Cartridges)
	require.NoError(t, syncErr)
	assert.Empty(t, repo.GetAllCartridges())
}

// TEST13005: a cartridge registry is read through its charter. The manifest
// is fetched from the location the charter names, and the charter is kept by
// anchor. An anchor with no charter is no registry; a manifest that names
// another registry, or another fabric than its charter, is refused — nothing
// of it is ingested.
func Test13005_a_cartridge_registry_is_read_through_its_charter(t *testing.T) {
	server, anchor := chartedRegistryServer(t, func(string, *CartridgeRegistry) {})
	repo := NewCartridgeRepo(3600)
	repo.httpClient = server.Client()
	response, err := repo.fetchRegistry(anchor)
	require.NoError(t, err)
	require.Len(t, response.Cartridges, 1, "the manifest at the charter's location was read")
	assert.Equal(t, "foo", response.Cartridges[0].Id)
	charter, ok := repo.Charter(anchor)
	require.True(t, ok, "the charter is kept by anchor")
	assert.Equal(t, testCartridgesSlug, charter.Slug)

	_, err = repo.fetchRegistry(server.URL + "/elsewhere")
	var repoErr *CartridgeRepoError
	require.True(t, errors.As(err, &repoErr), "%v", err)
	assert.Equal(t, "Unchartered", repoErr.Kind, "%v", err)

	for name, edit := range map[string]func(anchor string, m *CartridgeRegistry){
		"another registry's anchor": func(anchor string, m *CartridgeRegistry) { m.RegistryURL = anchor + "-other" },
		"another fabric":            func(_ string, m *CartridgeRegistry) { m.FabricRegistryURL = "https://fabric.other" },
	} {
		server, anchor := chartedRegistryServer(t, edit)
		repo := NewCartridgeRepo(3600)
		repo.httpClient = server.Client()
		_, err := repo.fetchRegistry(anchor)
		require.True(t, errors.As(err, &repoErr), "%s: %v", name, err)
		assert.Equal(t, "ParseError", repoErr.Kind, "%s: %v", name, err)
	}
}

// TEST13010: a slug is one registry's. A second anchor whose charter names a
// slug another registry already holds is refused at its charter and is never
// given that registry's folder; the registry that holds the slug syncs again
// under its own charter.
func Test13010_a_slug_is_one_registrys(t *testing.T) {
	const first = "https://first.example/cartridges"
	const second = "https://second.example/cartridges"
	repo := NewCartridgeRepo(3600)
	require.NoError(t, repo.admitCharter(first, cartridgesCharter(first, "shared")))

	err := repo.admitCharter(second, cartridgesCharter(second, "shared"))
	var repoErr *CartridgeRepoError
	require.True(t, errors.As(err, &repoErr), "a second registry with a held slug is refused: %v", err)
	assert.Equal(t, "CharterRefused", repoErr.Kind)
	assert.Contains(t, repoErr.Message, first, "the refusal names the holder")
	_, held := repo.Charter(second)
	assert.False(t, held, "the refused charter is not held")

	require.NoError(t, repo.admitCharter(first, cartridgesCharter(first, "shared")), "the holder syncs again")
	require.NoError(t, repo.admitCharter(second, cartridgesCharter(second, "second")), "a slug of its own is admitted")
	charter, _ := repo.Charter(first)
	assert.Equal(t, "shared", charter.Slug)
}
