package input_resolver

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/machinefabric/capdag-go/fabric"
	"github.com/machinefabric/capdag-go/media"
	"github.com/machinefabric/capdag-go/urn"
	"github.com/stretchr/testify/require"
)

func kindOf(t *testing.T, text string) *urn.MediaUrn {
	t.Helper()
	u, err := urn.NewMediaUrnFromString(text)
	require.NoError(t, err)
	return u
}

func unruledKind(t *testing.T, text string) fileMediaCandidate {
	return fileMediaCandidate{urn: kindOf(t, text)}
}

func patternedKind(t *testing.T, text, pattern string) fileMediaCandidate {
	return fileMediaCandidate{urn: kindOf(t, text), validation: &media.MediaValidation{Pattern: &pattern}}
}

func verdictOf(t *testing.T, owners, claimed []string) adapterVerdict {
	v := adapterVerdict{}
	for _, o := range owners {
		v.owners = append(v.owners, kindOf(t, o))
	}
	for _, c := range claimed {
		v.claimed = append(v.claimed, kindOf(t, c))
	}
	return v
}

// standingTexts is what stands, as text, or a failure when the file is refused.
func standingTexts(t *testing.T, bytes []byte, candidates []fileMediaCandidate, v adapterVerdict) []string {
	t.Helper()
	survivors, two, err := survivingCandidates(wholeContent(bytes), candidates, v)
	require.NoError(t, err)
	require.Nil(t, two, "the file is not refused")
	out := make([]string, 0, len(survivors))
	for _, s := range survivors {
		out = append(out, s.String())
	}
	return out
}

func refusedAs(t *testing.T, bytes []byte, candidates []fileMediaCandidate, v adapterVerdict) *twoKinds {
	t.Helper()
	_, two, err := survivingCandidates(wholeContent(bytes), candidates, v)
	require.NoError(t, err)
	require.NotNil(t, two, "the file is refused")
	return two
}

const (
	kindProse       = "media:enc=utf8;ext=txt;text=prose"
	kindPip         = "media:enc=utf8;ext=txt;text=pip-requirements"
	pipPattern      = `^(?:[A-Za-z0-9][A-Za-z0-9._-]*(?:[<>=!~]=?[^\s]+)?\s*(?:#.*)?\n?)+$`
	kindTypeScript  = "media:enc=utf8;ext=typescript"
	kindTransport   = "media:ext=ts;video"
	kindJSON        = "media:enc=utf8;ext=json;fmt=json"
	kindJSONRecord  = "media:enc=utf8;ext=json;fmt=json;record"
	kindJSONList    = "media:enc=utf8;ext=json;fmt=json;list"
	kindJSONRecords = "media:enc=utf8;ext=json;fmt=json;list;record"
)

func registryOf(t *testing.T, extension string, kinds ...string) *fabric.FabricRegistry {
	t.Helper()
	registry := fabric.NewForTest()
	for _, k := range kinds {
		require.NoError(t, registry.AddSpec(media.StoredMediaDef{
			Urn: k, MediaType: "application/octet-stream", Title: k, Extensions: []string{extension},
		}))
	}
	return registry
}

// TEST7331: an extension's file types are listed in the structural order of
// their URNs, never by their text: of two equally specific types whose URNs'
// text sorts the other way (`file-path` before `file;` as text, `file` before
// `file-path` as a key), the one whose tags say less first comes first, and a
// host that cannot ask takes it.
func Test7331_FileTypesOfAnExtensionAreInStructuralOrder(t *testing.T) {
	registry := registryOf(t, "foo", "media:ext=foo;file-path;sample", "media:ext=foo;file;sample")
	defs, err := registry.FileMediaForExtension("foo")
	require.NoError(t, err)
	urns := make([]string, 0, len(defs))
	for _, d := range defs {
		urns = append(urns, kindOf(t, d.Urn).String())
	}
	first := kindOf(t, "media:ext=foo;file;sample").String()
	second := kindOf(t, "media:ext=foo;file-path;sample").String()
	require.Less(t, second, first, "the URNs' text sorts the other way")
	require.Equal(t, []string{first, second}, urns)
	primary, ok, err := PrimaryMedia(urns)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, first, primary, "of two equally specific types, the structurally first is the primary")
}

// TEST7332: a `.txt` is presumed prose by its extension, and what its bytes
// prove outweighs that presumption: content pip requirements' pattern matches
// is pip requirements alone, and any other `.txt` (prose, empty) is prose
// alone. The two are values of one key, so no file is both.
func Test7332_AProvenKindOutweighsThePresumptionItIsDisjointFrom(t *testing.T) {
	candidates := []fileMediaCandidate{unruledKind(t, kindProse), patternedKind(t, kindPip, pipPattern)}
	require.Equal(t, []string{kindPip},
		standingTexts(t, []byte("requests==2.31.0\nnumpy>=1.26\n"), candidates, adapterVerdict{}),
		"a requirements file is pip requirements alone")
	for _, prose := range []string{"Dear reader, this is a note.\n", ""} {
		require.Equal(t, []string{kindProse}, standingTexts(t, []byte(prose), candidates, adapterVerdict{}),
			"%q is prose alone", prose)
	}
}

// TEST7333: an owned candidate a consulted cartridge claims is proven, so the
// presumption disjoint from it falls; unclaimed, it does not stand and the
// presumption does.
func Test7333_AClaimedCandidateMakesThePresumptionFall(t *testing.T) {
	candidates := []fileMediaCandidate{unruledKind(t, kindProse), unruledKind(t, kindPip)}
	require.Equal(t, []string{kindPip},
		standingTexts(t, []byte("requests\n"), candidates, verdictOf(t, []string{kindPip}, []string{kindPip})))
	require.Equal(t, []string{kindProse},
		standingTexts(t, []byte("requests\n"), candidates, verdictOf(t, []string{kindPip}, nil)))
}

// TEST7334: two candidates of one extension that no file is at once, neither
// ruled nor owned, both stand on the extension alone: detection refuses the
// file, naming both, rather than calling it two things.
func Test7334_TwoUnprovenDisjointCandidatesRefuseTheFile(t *testing.T) {
	registry := registryOf(t, "ts", kindTypeScript, kindTransport)
	path := filepath.Join(t.TempDir(), "main.ts")
	require.NoError(t, os.WriteFile(path, []byte("export const x = 1;\n"), 0o644))
	_, err := DetectFileMedia(context.Background(), path, registry, NoAdapters{}, NoInvoker{}, NewValueAdapterRegistry())
	require.Error(t, err)
	refused, ok := err.(*InputResolverError)
	require.True(t, ok, "an InputResolverError, got %v", err)
	require.Equal(t, InputErrTwoKinds, refused.Kind)
	require.Equal(t, []any{kindTypeScript, kindTransport, false}, []any{refused.First, refused.Second, refused.Proven})
	require.Equal(t, fmt.Sprintf(
		"%s could be '%s' or '%s': nothing in its bytes proves either, and no file is both",
		path, kindTypeScript, kindTransport), err.Error())
}

// TEST7335: of two disjoint candidates of one extension, the one a consulted
// cartridge owns and claims stands alone.
func Test7335_AClaimSettlesTwoDisjointCandidates(t *testing.T) {
	candidates := []fileMediaCandidate{unruledKind(t, kindTypeScript), unruledKind(t, kindTransport)}
	require.Equal(t, []string{kindTransport},
		standingTexts(t, []byte{0x47}, candidates, verdictOf(t, []string{kindTransport}, []string{kindTransport})))
}

// TEST7336: two disjoint candidates whose content rules the file both meets:
// its evidence contradicts itself, and the file is refused, naming both as
// proven.
func Test7336_TwoProvenDisjointCandidatesRefuseTheFile(t *testing.T) {
	candidates := []fileMediaCandidate{patternedKind(t, kindProse, "."), patternedKind(t, kindPip, pipPattern)}
	two := refusedAs(t, []byte("requests\n"), candidates, adapterVerdict{})
	require.Equal(t, []any{kindProse, kindPip, true}, []any{two.first.String(), two.second.String(), two.proven})
}

// TEST7337: a cartridge that owns two disjoint candidates and claims both
// proves two things no file is: the file is refused, naming both as proven.
func Test7337_ACartridgeClaimingTwoDisjointKindsRefusesTheFile(t *testing.T) {
	candidates := []fileMediaCandidate{unruledKind(t, kindJSONList), unruledKind(t, kindJSONRecord)}
	two := refusedAs(t, []byte("{}"), candidates,
		verdictOf(t, []string{kindJSON}, []string{kindJSONRecord, kindJSONList}))
	require.Equal(t, []any{kindJSONList, kindJSONRecord, true}, []any{two.first.String(), two.second.String(), two.proven})
}

// TEST7338: candidates and claims are complete kinds. With the four JSON file
// types owned by an adapter of `media:enc=utf8;ext=json;fmt=json`, the claim of
// a record proves the record alone: read complete, the bare JSON file type is
// JSON that is neither a list nor a record, which a record is not, so it does
// not stand.
func Test7338_AClaimProvesOnlyTheKindItNames(t *testing.T) {
	candidates := []fileMediaCandidate{
		unruledKind(t, kindJSON), unruledKind(t, kindJSONList), unruledKind(t, kindJSONRecords), unruledKind(t, kindJSONRecord),
	}
	require.Equal(t, []string{kindJSONRecord},
		standingTexts(t, []byte(`{"a": 1}`), candidates, verdictOf(t, []string{kindJSON}, []string{kindJSONRecord})))
}

// TEST7339: before its content is read, a file of an extension may be any of
// the extension's kinds: each, read complete, is a base, and every one is
// listed, in the candidates' order.
func Test7339_ExtensionMediaListsEveryKindOfTheExtension(t *testing.T) {
	registry := registryOf(t, "json", kindJSON, kindJSONRecord, kindJSONList, kindJSONRecords)
	kinds, err := ExtensionMedia("json", registry)
	require.NoError(t, err)
	require.Equal(t, []string{kindJSON, kindJSONList, kindJSONRecords, kindJSONRecord}, kinds)
}

const (
	kindTSCode  = "media:code;enc=utf8;ext=typescript;typescript"
	kindTSVideo = "media:ext=ts;video"
)

// TEST7411: a file known by its name alone is the join of its extension's
// kinds, never one of them: a .txt that may be prose, which nothing rules, or
// pip requirements, which a pattern proves, is either, and so
// text=prose|pip-requirements, whose every shape is a file type. Of the two
// equally specific kinds no order picks one. A single kind is itself.
func Test7411_AFileByItsExtensionAloneIsTheJoinOfItsKinds(t *testing.T) {
	registry := registryOf(t, "txt", kindProse)
	pattern := pipPattern
	require.NoError(t, registry.AddSpec(media.StoredMediaDef{
		Urn: kindPip, MediaType: "application/octet-stream", Title: kindPip, Extensions: []string{"txt"},
		Validation: &media.MediaValidation{Pattern: &pattern},
	}))
	require.NoError(t, registry.AddSpec(media.StoredMediaDef{
		Urn: kindJSON, MediaType: "application/octet-stream", Title: kindJSON, Extensions: []string{"json"},
	}))

	txt, err := ExtensionType("TXT", registry)
	require.NoError(t, err)
	require.True(t, txt.IsEquivalent(kindOf(t, "media:enc=utf8;ext=txt;text=prose|pip-requirements")), "%s", txt)
	require.False(t, txt.IsEquivalent(kindOf(t, kindProse)) || txt.IsEquivalent(kindOf(t, kindPip)),
		"neither kind is what it is: %s", txt)
	jsonType, err := ExtensionType("json", registry)
	require.NoError(t, err)
	require.True(t, jsonType.IsEquivalent(kindOf(t, kindJSON)), "%s", jsonType)
	_, err = ExtensionType("zzzz", registry)
	unknown, ok := err.(*InputResolverError)
	require.True(t, ok, "%v", err)
	require.Equal(t, InputErrUnknownExtension, unknown.Kind)
	require.Equal(t, "zzzz", unknown.Extension)
}

// TEST7412: an extension whose kinds join to a type with a shape that is no
// file type names no source, and is refused naming its kinds: a .ts is
// TypeScript or an MPEG transport stream, and their join is open at every key
// where the two differ, so one of its shapes is UTF-8 text with ext=ts, which
// no file type is.
func Test7412_AnExtensionWhoseJoinIsNoFileTypeNamesNoSource(t *testing.T) {
	registry := registryOf(t, "ts", kindTSCode, kindTSVideo)

	_, err := ExtensionType("ts", registry)
	refused, ok := err.(*InputResolverError)
	require.True(t, ok, "%v", err)
	require.Equal(t, InputErrNamesNoSource, refused.Kind, "a .ts file is refused as naming no source: %v", err)
	require.Equal(t, "ts", refused.Extension)
	require.Equal(t, []string{kindTSCode, kindTSVideo}, refused.Kinds)
	join := urn.LeastUpperBound([]*urn.MediaUrn{kindOf(t, kindTSCode), kindOf(t, kindTSVideo)})
	require.True(t, kindOf(t, refused.Join).IsEquivalent(join), "%s", refused.Join)
	require.Equal(t,
		fmt.Sprintf("a .ts file names no source: by its extension alone it is one of '%s' and '%s', "+
			"whose join '%s' has a shape that is no file type", kindTSCode, kindTSVideo, refused.Join),
		err.Error())
}

const (
	kindDatText   = "media:enc=utf8;ext=dat"
	kindDatBinary = "media:ext=dat;packed"
)

// TEST7340: what a kind says of its encoding, its bytes show. A kind that says
// enc=utf8 is refuted by bytes that are no UTF-8, whatever rules it declares,
// so the other kind of its extension stands alone; UTF-8 bytes prove nothing,
// and the two kinds, unproven, refuse the file. A character the read window of
// a longer file divides at its end is the window's, not the encoding's; the
// same cut ending a whole file is no UTF-8.
func Test7340_AKindSayingUtf8IsRefutedByBytesThatAreNoUtf8(t *testing.T) {
	binary := []byte{0xff, 0xfe, 0x00}
	candidates := []fileMediaCandidate{unruledKind(t, kindDatText), unruledKind(t, kindDatBinary)}
	require.Equal(t, []string{kindDatBinary}, standingTexts(t, binary, candidates, adapterVerdict{}))
	two := refusedAs(t, []byte("plain words"), candidates, adapterVerdict{})
	require.Equal(t, []any{kindDatText, kindDatBinary, false}, []any{two.first.String(), two.second.String(), two.proven},
		"UTF-8 bytes refute nothing and prove nothing")
	ruled := []fileMediaCandidate{patternedKind(t, kindDatText, ".*"), unruledKind(t, kindDatBinary)}
	require.Equal(t, []string{kindDatBinary}, standingTexts(t, binary, ruled, adapterVerdict{}),
		"a pattern the kind declares does not save it from bytes that are no UTF-8")
	cut := []byte{'c', 'a', 'f', 0xc3}
	textAlone := []fileMediaCandidate{unruledKind(t, kindDatText)}
	survivors, refused, err := survivingCandidates(content{bytes: cut, whole: false}, textAlone, adapterVerdict{})
	require.NoError(t, err)
	require.Nil(t, refused)
	require.Len(t, survivors, 1, "the window of a longer file divides a character at its end")
	survivors, refused, err = survivingCandidates(wholeContent(cut), textAlone, adapterVerdict{})
	require.NoError(t, err)
	require.Nil(t, refused)
	require.Empty(t, survivors, "a whole file ending in half a character is no UTF-8")
}

// TEST7341: through detection of real files: a UTF-8 file longer than the read
// window, whose window ends inside a character, is detected as its UTF-8 kind;
// the same window's bytes as a whole file end in half a character, are no
// UTF-8, and are none of the extension's kinds.
func Test7341_ACharacterTheWindowDividesIsTheWindows(t *testing.T) {
	registry := registryOf(t, "dat", kindDatText)
	longer := append([]byte(strings.Repeat("a", MaxContentInspectionBytes-1)), []byte("éb")...)
	dir := t.TempDir()
	longPath := filepath.Join(dir, "long.dat")
	require.NoError(t, os.WriteFile(longPath, longer, 0o644))
	found, err := DetectFileMedia(context.Background(), longPath, registry, NoAdapters{}, NoInvoker{}, NewValueAdapterRegistry())
	require.NoError(t, err, "a character the window divides is the window's")
	require.Equal(t, []string{kindDatText}, found.Media)
	cutPath := filepath.Join(dir, "cut.dat")
	require.NoError(t, os.WriteFile(cutPath, longer[:MaxContentInspectionBytes], 0o644))
	_, err = DetectFileMedia(context.Background(), cutPath, registry, NoAdapters{}, NoInvoker{}, NewValueAdapterRegistry())
	require.Error(t, err, "a whole file ending in half a character is no UTF-8")
	refused, ok := err.(*InputResolverError)
	require.True(t, ok, "an InputResolverError, got %v", err)
	require.Equal(t, InputErrInspectionFailed, refused.Kind)
}

// TEST7343: only a valid sequence the window cuts short is the window's: a
// lead byte that begins a sequence, followed by fewer bytes than it needs, each
// in its lead's range. A window ending in a byte that begins no sequence (FF,
// F5, C0) or in a lead followed by a byte outside its range (E0 80, ED A0,
// F0 80, F4 90) is no UTF-8, and a kind saying enc=utf8 does not stand on it.
func Test7343_OnlyAValidSequenceTheWindowCutsIsTheWindows(t *testing.T) {
	textAlone := []fileMediaCandidate{unruledKind(t, kindDatText)}
	standing := func(tail []byte) int {
		window := append([]byte("caf"), tail...)
		survivors, refused, err := survivingCandidates(content{bytes: window, whole: false}, textAlone, adapterVerdict{})
		require.NoError(t, err)
		require.Nil(t, refused)
		return len(survivors)
	}
	for _, tail := range [][]byte{{0xc3}, {0xe0, 0xa0}, {0xed, 0x9f}, {0xf0, 0x90, 0x80}, {0xf4, 0x8f, 0xbf}} {
		require.Equal(t, 1, standing(tail), "% x begins a character the window divides", tail)
	}
	for _, tail := range [][]byte{{0xff}, {0xf5}, {0xc0}, {0xe0, 0x80}, {0xed, 0xa0}, {0xf0, 0x80}, {0xf4, 0x90}} {
		require.Equal(t, 0, standing(tail), "% x begins no character, so the window is no UTF-8", tail)
	}
}

const (
	kindTSSource = "media:code;enc=utf8;ext=typescript;typescript"
	kindTSStream = "media:ext=ts;video"
)

func signedKind(t *testing.T, text, hexBytes string, offset int, stride *int) fileMediaCandidate {
	return fileMediaCandidate{
		urn:        kindOf(t, text),
		validation: &media.MediaValidation{Signature: &media.ByteSignature{Hex: hexBytes, Offset: offset, Stride: stride}},
	}
}

// transportStream is `packets` 188-byte packets, each opening with the sync
// byte 0x47 and filled with bytes that are no UTF-8.
func transportStream(packets int) []byte {
	stream := make([]byte, packets*188)
	for i := range stream {
		stream[i] = 0xff
	}
	for p := 0; p < packets; p++ {
		stream[p*188] = 0x47
	}
	return stream
}

// TEST7342: a byte signature is judged on a file's raw bytes: met when its
// bytes stand at its offset and at every stride after it whose whole signature
// the bytes read hold, unmet when one is missing or the bytes are shorter than
// offset and signature. So of `.ts`'s two kinds, an MPEG transport stream is
// the stream alone, a UTF-8 file is TypeScript, the presumption, alone, and
// bytes that are neither are no kind of `.ts`. A malformed signature is an
// error naming its definition and the field; a value is held to a signature by
// its UTF-8 bytes.
func Test7342_AByteSignatureTellsATransportStreamFromTypescript(t *testing.T) {
	stride := 188
	candidates := []fileMediaCandidate{unruledKind(t, kindTSSource), signedKind(t, kindTSStream, "47", 0, &stride)}
	stream := transportStream(4)
	require.Equal(t, []string{kindTSStream}, standingTexts(t, stream, candidates, adapterVerdict{}))
	broken := append([]byte(nil), stream...)
	broken[188*2] = 0x00
	require.Empty(t, standingTexts(t, broken, candidates, adapterVerdict{}),
		"a packet without its sync byte: neither a stream nor UTF-8")
	require.Equal(t, []string{kindTSStream}, standingTexts(t, transportStream(3)[:188*2+40], candidates, adapterVerdict{}),
		"a stream cut inside a packet is judged by what the bytes hold")
	require.Equal(t, []string{kindTSSource}, standingTexts(t, []byte("export const x = 1;\n"), candidates, adapterVerdict{}))
	require.Empty(t, standingTexts(t, []byte{}, []fileMediaCandidate{signedKind(t, kindTSStream, "47", 0, &stride)}, adapterVerdict{}),
		"bytes shorter than offset and signature do not hold it")
	require.Equal(t, []string{kindTSStream},
		standingTexts(t, []byte{0x89, 0x50, 0x4e, 0x47, 0x0d}, []fileMediaCandidate{signedKind(t, kindTSStream, "89504e47", 0, nil)}, adapterVerdict{}),
		"without a stride the signature stands once, at its offset")
	zero := 0
	for _, c := range []struct {
		hex    string
		stride *int
		field  string
	}{{"4g", nil, "signature.hex '4g'"}, {"4", nil, "signature.hex '4'"}, {"4A", nil, "signature.hex '4A'"}, {"47", &zero, "signature.stride '0'"}} {
		_, _, err := survivingCandidates(wholeContent(stream), []fileMediaCandidate{signedKind(t, kindTSStream, c.hex, 0, c.stride)}, adapterVerdict{})
		require.Error(t, err)
		require.Contains(t, err.Error(), kindTSStream)
		require.Contains(t, err.Error(), c.field)
	}
	held := &media.MediaValidation{Signature: &media.ByteSignature{Hex: "4d5a", Offset: 0}}
	violation, err := held.Violation("MZ90")
	require.NoError(t, err)
	require.Equal(t, "", violation, "a string is held to it by its UTF-8 bytes")
	violation, err = held.Violation("ZM")
	require.NoError(t, err)
	require.Equal(t, "signature '4d5a' at 0", violation)
	violation, err = held.Violation(3)
	require.NoError(t, err)
	require.Equal(t, "signature '4d5a' at 0", violation, "no other value bears one")
}

// TEST7344: a byte signature is read as a definition declares it: a stride of
// null is no stride, so the signature stands once, at its offset, and a value
// breaking it is told so without a stride; a field a signature does not have,
// and a signature without its hex or offset, are refused, naming the field.
func Test7344_AByteSignatureIsReadStrictly(t *testing.T) {
	read := func(signature string) (*media.MediaValidation, error) {
		var validation media.MediaValidation
		err := json.Unmarshal([]byte(`{"signature": `+signature+`}`), &validation)
		return &validation, err
	}
	once, err := read(`{"hex": "47", "offset": 0, "stride": null}`)
	require.NoError(t, err, "a stride of null is no stride")
	stream := fileMediaCandidate{urn: kindOf(t, kindTSStream), validation: once}
	require.Equal(t, []string{kindTSStream}, standingTexts(t, []byte{0x47, 0xff, 0xff}, []fileMediaCandidate{stream}, adapterVerdict{}),
		"the signature stands once, at its offset")
	violation, err := once.Violation("G")
	require.NoError(t, err)
	require.Equal(t, "", violation)
	violation, err = once.Violation("x")
	require.NoError(t, err)
	require.Equal(t, "signature '47' at 0", violation)
	for _, c := range []struct{ signature, field string }{
		{`{"hex": "47", "offset": 0, "strides": 188}`, "strides"},
		{`{"hex": "47"}`, "offset"},
		{`{"offset": 0}`, "hex"},
	} {
		_, err := read(c.signature)
		require.Error(t, err, c.field)
		require.Contains(t, err.Error(), c.field)
	}
}
