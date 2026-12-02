package cap_test

// A media URN a cap names resolves to the definition of each shape of its
// base: a value is the URN's when some one of them takes it, and a reference
// the registry holds no definition of a shape of is refused naming the shape.
// These tests hold the cap package to the fabric registry itself, which an
// in-package test cannot import.

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/fabric"
	"github.com/machinefabric/capdag-go/media"
	"github.com/machinefabric/capdag-go/urn"
)

const (
	sizeMedia  = "media:enc=utf8;size=large|small"
	smallMedia = "media:enc=utf8;size=small"
	largeMedia = "media:enc=utf8;size=large"
)

// sizeDef is a media definition with a JSON schema and the rules it states.
func sizeDef(mediaUrn string, schema any, validation *media.MediaValidation) media.StoredMediaDef {
	return media.StoredMediaDef{
		Urn:        mediaUrn,
		MediaType:  "text/plain",
		Title:      mediaUrn,
		Schema:     schema,
		Validation: validation,
	}
}

// sizeRegistry holds the definitions of the two shapes of sizeMedia: a small
// size of at most 3 bytes and a large one of at least 10.
func sizeRegistry(t *testing.T) *fabric.FabricRegistry {
	t.Helper()
	registry := fabric.NewForTest()
	maxLength, minLength := 3, 10
	require.NoError(t, registry.AddSpec(sizeDef(smallMedia,
		map[string]any{"type": "string", "maxLength": 3}, &media.MediaValidation{MaxLength: &maxLength})))
	require.NoError(t, registry.AddSpec(sizeDef(largeMedia,
		map[string]any{"type": "string", "minLength": 10}, &media.MediaValidation{MinLength: &minLength})))
	return registry
}

func mustCapUrn(t *testing.T, text string) *urn.CapUrn {
	t.Helper()
	parsed, err := urn.NewCapUrnFromString(text)
	require.NoError(t, err, text)
	return parsed
}

// namesEachDefinition fails unless refusal names both shapes' definitions.
func namesEachDefinition(t *testing.T, refusal error) {
	t.Helper()
	require.Error(t, refusal, "a value of neither shape is refused")
	assert.Contains(t, refusal.Error(), smallMedia, "each definition is named")
	assert.Contains(t, refusal.Error(), largeMedia, "each definition is named")
}

// TEST7352: an argument whose type names a set of values is held to the definition of each shape: a value one of them takes passes, and one none takes is refused naming each definition. The schema validator holds it the same way.
func Test7352_AnArgumentOfASetOfValuesIsHeldToAShapesDefinition(t *testing.T) {
	registry := sizeRegistry(t)
	measure := cap.NewCap(mustCapUrn(t, `cap:in="media:void";measure;out="media:void"`), "Measure", []string{"measure"})
	position := 0
	arg := cap.NewCapArg(sizeMedia, "size", true, []cap.ArgSource{{Position: &position}})
	measure.AddArg(arg)

	validator := cap.NewInputValidator()
	for _, taken := range []string{"ab", "abcdefghijk"} {
		assert.NoError(t, validator.ValidateArguments(measure, []any{taken}, registry), "'%s' is a value of one shape", taken)
	}
	refusal := validator.ValidateArguments(measure, []any{"abcdef"}, registry)
	namesEachDefinition(t, refusal)
	var invalid *cap.ValidationError
	require.True(t, errors.As(refusal, &invalid))
	assert.Equal(t, "InvalidArgumentType", invalid.Type, "the value is refused once")
	refused := make([]string, 0, len(invalid.Refusals))
	for _, r := range invalid.Refusals {
		refused = append(refused, r.MediaUrn)
	}
	assert.ElementsMatch(t, []string{smallMedia, largeMedia}, refused, "one refusal for every shape")

	schemas := cap.NewSchemaValidator()
	for _, taken := range []string{"ab", "abcdefghijk"} {
		assert.NoError(t, schemas.ValidateArgument(&arg, taken, registry), "'%s' matches one shape's schema", taken)
	}
	namesEachDefinition(t, schemas.ValidateArgument(&arg, "abcdef", registry))
}

// TEST7353: an output whose type names a set of values is held to the definition of each shape, as an argument is.
func Test7353_AnOutputOfASetOfValuesIsHeldToAShapesDefinition(t *testing.T) {
	registry := sizeRegistry(t)
	measure := cap.NewCap(mustCapUrn(t, `cap:in="media:void";measure;out="`+sizeMedia+`"`), "Measure", []string{"measure"})
	output := cap.NewCapOutput(sizeMedia, "size", "The size")
	measure.AddOutput(*output)

	validator := cap.NewOutputValidator()
	for _, taken := range []string{"ab", "abcdefghijk"} {
		assert.NoError(t, validator.ValidateOutput(measure, taken, registry), "'%s' is a value of one shape", taken)
	}
	refusal := validator.ValidateOutput(measure, "abcdef", registry)
	namesEachDefinition(t, refusal)
	var invalid *cap.ValidationError
	require.True(t, errors.As(refusal, &invalid))
	assert.Equal(t, "InvalidOutputType", invalid.Type, "the value is refused once")

	schemas := cap.NewSchemaValidator()
	for _, taken := range []string{"ab", "abcdefghijk"} {
		assert.NoError(t, schemas.ValidateOutput(output, taken, registry), "'%s' matches one shape's schema", taken)
	}
	namesEachDefinition(t, schemas.ValidateOutput(output, "abcdef", registry))
}

// TEST7356: a media definition's profile URL is no rule: a definition naming a profile and declaring neither a schema nor validation keys takes every value, a string under a URL ending /schema/integer among them, as an argument's value and as an output, and nothing is fetched from the URL.
func Test7356_AProfileUrlIsNoRuleAndNothingIsFetched(t *testing.T) {
	const count = "media:count;numeric"
	var requests atomic.Int64
	served := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"type": "integer"}`))
	}))
	t.Cleanup(served.Close)
	registry := fabric.NewForTest()
	require.NoError(t, registry.AddSpec(media.StoredMediaDef{
		Urn:        count,
		MediaType:  "application/json",
		Title:      "Count",
		ProfileURI: served.URL + "/schema/integer",
	}))
	counting := cap.NewCap(mustCapUrn(t, `cap:in="media:void";count;out="`+count+`"`), "Count", []string{"count"})
	position := 0
	counting.AddArg(cap.NewCapArg(count, "count", true, []cap.ArgSource{{Position: &position}}))
	counting.AddOutput(*cap.NewCapOutput(count, "count", "The count"))

	inputs := cap.NewInputValidator()
	outputs := cap.NewOutputValidator()
	for _, value := range []interface{}{"twelve", 2.5, map[string]interface{}{"n": 1}, 12} {
		assert.NoError(t, inputs.ValidateArguments(counting, []interface{}{value}, registry), "%v is an argument value", value)
		assert.NoError(t, outputs.ValidateOutput(counting, value, registry), "%v is an output", value)
	}
	assert.Equal(t, int64(0), requests.Load(), "nothing is fetched from a profile URL")
}

// TEST7355: the cap's media references resolve shape by shape: save-as-txt, whose input is prose or pip requirements content that is no file and whose output is either as a `.txt`, is accepted when the registry holds the definition of each shape, and refused, naming the reference, when it lacks one.
func Test7355_SaveAsTxtsReferencesResolveShapeByShape(t *testing.T) {
	const content = "media:enc=utf8;text=prose|pip-requirements;!ext"
	const txt = "media:enc=utf8;ext=txt;text=prose|pip-requirements"
	saveAsTxt := cap.NewCap(mustCapUrn(t, `cap:in="`+content+`";save;out="`+txt+`"`), "Save as TXT", []string{"save-as-txt"})
	stdin := content
	saveAsTxt.AddArg(cap.NewCapArg(content, "content", true, []cap.ArgSource{{Stdin: &stdin}}))
	saveAsTxt.AddOutput(*cap.NewCapOutput(txt, "txt", "The text file"))
	registryHolding := func(urns ...string) *fabric.FabricRegistry {
		registry := fabric.NewForTest()
		for _, u := range urns {
			require.NoError(t, registry.AddSpec(media.StoredMediaDef{Urn: u, MediaType: "text/plain", Title: u}))
		}
		return registry
	}

	everyShape := registryHolding(
		"media:enc=utf8;text=prose",
		"media:enc=utf8;text=pip-requirements",
		"media:enc=utf8;ext=txt;text=prose",
		"media:enc=utf8;ext=txt;text=pip-requirements",
	)
	assert.NoError(t, cap.ValidateMediaUrnReferences(saveAsTxt, everyShape), "every shape has its definition")
	assert.NoError(t, cap.NewCapValidationCoordinator().ValidateCapSchema(saveAsTxt, everyShape), "every shape has its definition")

	lacking := registryHolding(
		"media:enc=utf8;text=prose",
		"media:enc=utf8;text=pip-requirements",
		"media:enc=utf8;ext=txt;text=prose",
	)
	lacking.SetOffline(true)
	err := cap.ValidateMediaUrnReferences(saveAsTxt, lacking)
	var refused *cap.ValidationError
	require.True(t, errors.As(err, &refused), "a shape with no definition must be refused, got %v", err)
	require.Equal(t, "UnresolvableMediaUrn", refused.Type, "%v", err)
	txtUrn, perr := urn.NewMediaUrnFromString(txt)
	require.NoError(t, perr)
	assert.Equal(t, txtUrn.String(), refused.MediaUrn)
	assert.Equal(t, "media:enc=utf8;ext=txt;text=pip-requirements", refused.Shape)
}
