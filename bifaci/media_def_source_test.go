package bifaci

import (
	"fmt"
	"testing"

	"github.com/machinefabric/capdag-go/media"
	"github.com/machinefabric/capdag-go/urn"
	"github.com/stretchr/testify/require"
)

// testMediaDefSource is a media-def lookup backed by a plain map.
//
// The registry itself is tested in package `fabric`; these tests exercise the
// code that CONSULTS a registry, and an in-package test file here cannot import
// `fabric` (it imports this package, so the test binary would cycle). A map is
// the whole contract this package needs.
type testMediaDefSource struct {
	specs map[string]media.StoredMediaDef
}

func newTestMediaDefSource() *testMediaDefSource {
	return &testMediaDefSource{
		specs: make(map[string]media.StoredMediaDef),
	}
}

// AddSpec holds a media def under its URN's canonical text, as the registry's
// AddSpec does, and refuses one whose URN does not parse.
func (s *testMediaDefSource) AddSpec(spec media.StoredMediaDef) error {
	parsed, err := urn.NewMediaUrnFromString(spec.Urn)
	if err != nil {
		return err
	}
	s.specs[parsed.String()] = spec
	return nil
}

func (s *testMediaDefSource) GetMediaDef(urnOrAlias string) (*media.StoredMediaDef, error) {
	return s.GetCachedMediaDef(urnOrAlias)
}

func (s *testMediaDefSource) GetCachedMediaDef(urnOrAlias string) (*media.StoredMediaDef, error) {
	normalized := urnOrAlias
	if parsed, err := urn.NewMediaUrnFromString(urnOrAlias); err == nil {
		normalized = parsed.String()
	}
	spec, ok := s.specs[normalized]
	if !ok {
		return nil, absentFromTestSource{urnOrAlias}
	}
	return &spec, nil
}

// absentFromTestSource is the test source's answer that it holds no
// definition of urn, as the registry's not-found is.
type absentFromTestSource struct{ urn string }

func (a absentFromTestSource) Error() string {
	return fmt.Sprintf("media URN '%s' not found in the test source", a.urn)
}

func (a absentFromTestSource) HoldsNone() bool { return true }

// oneDefinition takes what a resolution of a URN of one kind gave and is its
// one definition, failing the test on an error or on any other count.
func oneDefinition(t *testing.T) func([]*media.ResolvedMediaDef, error) *media.ResolvedMediaDef {
	return func(definitions []*media.ResolvedMediaDef, err error) *media.ResolvedMediaDef {
		t.Helper()
		require.NoError(t, err)
		require.Len(t, definitions, 1, "a URN of one kind resolves to one definition")
		return definitions[0]
	}
}
