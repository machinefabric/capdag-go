package urn

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	capformal "github.com/machinefabric/capdag-go/formal"
	"github.com/machinefabric/capdag-go/standard"
	taggedurn "github.com/machinefabric/tagged-urn-go"
	taggedformal "github.com/machinefabric/tagged-urn-go/formal"
)

// MediaUrn represents a media type URN with semantic tags
// Wraps TaggedUrn with media-specific functionality
type MediaUrn struct {
	inner *taggedurn.TaggedUrn
}

// MediaUrnError represents errors that can occur during media URN operations.
type MediaUrnError struct {
	Code    int
	Message string
}

func (e *MediaUrnError) Error() string {
	return e.Message
}

// Error codes for media URN operations.
const (
	// ErrorMediaVoidNotAtomic is returned when a media URN combines the
	// `void` marker tag with any other tag. media:void is the
	// type-theoretic unit and admits no refinements; reasons or
	// labels belong on cap-tags or args, not as media URN tags.
	ErrorMediaVoidNotAtomic = 100
)

// NewMediaUrnFromString parses a media URN string. Enforces media:void
// atomicity: refinements like media:void;text or media:void;reason=warmup
// are rejected at parse time.
func NewMediaUrnFromString(s string) (*MediaUrn, error) {
	urn, err := taggedurn.NewTaggedUrnFromString(s)
	if err != nil {
		return nil, err
	}

	if urn.GetPrefix() != "media" {
		return nil, &taggedurn.TaggedUrnError{
			Code:    taggedurn.ErrorPrefixMismatch,
			Message: fmt.Sprintf("invalid prefix for media URN: expected 'media:', got '%s:'", urn.GetPrefix()),
		}
	}

	// Enforce media:void atomicity. The unit type has no lattice
	// underneath it; refinements are conceptually wrong. Only the void
	// marker is atomic: media:!void;… and media:?void;… do not say void.
	allTags := urn.AllTags()
	if urn.HasMarkerTag("void") && len(allTags) > 1 {
		extras := make([]string, 0, len(allTags)-1)
		for k := range allTags {
			if k != "void" {
				extras = append(extras, k)
			}
		}
		sort.Strings(extras)
		return nil, &MediaUrnError{
			Code: ErrorMediaVoidNotAtomic,
			Message: fmt.Sprintf(
				"media:void is atomic and cannot be refined; got extra tag(s): %s. "+
					"Move why/how this void is used into cap-tags or args, not the media URN.",
				strings.Join(extras, ", ")),
		}
	}

	return &MediaUrn{inner: urn}, nil
}

// String returns the canonical string representation
func (m *MediaUrn) String() string {
	if m.inner == nil {
		return ""
	}
	return m.inner.String()
}

// HasTag checks if the URN has a specific tag (presence check)
func (m *MediaUrn) HasTag(tag string) bool {
	if m.inner == nil {
		return false
	}
	_, ok := m.inner.GetTag(tag)
	return ok
}

// GetTag returns the constraint this media writes for a key, and whether it
// mentions it.
func (m *MediaUrn) GetTag(tag string) (taggedurn.Constraint, bool) {
	if m.inner == nil {
		return nil, false
	}
	return m.inner.GetTag(tag)
}

// ExactValue is the exact value this media writes for a key (key=value), and
// whether it writes one; false when it does not mention the key or constrains it
// in another form.
func (m *MediaUrn) ExactValue(tag string) (string, bool) {
	c, ok := m.GetTag(tag)
	if !ok {
		return "", false
	}
	return taggedurn.ExactValue(c)
}

// IsVoid returns true if this represents void/no data — the **unit
// type** in the type-theoretic reading. media:void is the nullary
// value. NOT "invalid" or "absent".
//
// True only for the void marker (`void`, the constraint present): `media:!void` says
// the media must not be void, and `media:?void` leaves it open.
func (m *MediaUrn) IsVoid() bool {
	return m.hasMarkerTag("void")
}

// IsTop returns true if this is the **top** media URN — the universal
// wildcard `media:` with no tags. Order-theoretically every other
// media URN conformsTo this one. Distinct from IsVoid: top means "any
// data type accepted here," void means "no data flows here."
func (m *MediaUrn) IsTop() bool {
	if m.inner == nil {
		return false
	}
	return len(m.inner.AllTags()) == 0
}

// IsJson returns true iff the content serialization format is JSON (`fmt=json`).
// The serialization format is the single `fmt=` axis — `fmt=json` marks JSON
// content regardless of whether it also came from a `.json` file (`ext=json`).
func (m *MediaUrn) IsJson() bool {
	val, ok := m.ExactValue("fmt")
	return ok && val == "json"
}

// IsYaml returns true iff the content serialization format is YAML (`fmt=yaml`).
func (m *MediaUrn) IsYaml() bool {
	val, ok := m.ExactValue("fmt")
	return ok && val == "yaml"
}

// IsCsv returns true iff the content serialization format is CSV (`fmt=csv`).
//
// CSV content is identified by the `fmt=csv` content-format tag — the only form
// the catalog publishes. A `.csv` file on disk carries `ext=csv` *and* `fmt=csv`;
// the file-type tag alone (`ext=csv`) does not make a value CSV content.
func (m *MediaUrn) IsCsv() bool {
	val, ok := m.ExactValue("fmt")
	return ok && val == "csv"
}

// comparable returns both sides' tagged URNs for a comparison named name. A
// MediaUrn with no URN is a programming error, not a media type that matches
// nothing, so it panics naming the comparison.
func (m *MediaUrn) comparable(name string, other *MediaUrn) (*taggedurn.TaggedUrn, *taggedurn.TaggedUrn) {
	if m == nil || m.inner == nil || other == nil || other.inner == nil {
		panic(fmt.Sprintf("capdag: MediaUrn.%s on a MediaUrn with no URN", name))
	}
	return m.inner, other.inner
}

// mediaAnswer returns a comparison's answer. The tagged-URN comparisons fail only
// on a prefix mismatch, which two media URNs never have.
func mediaAnswer(match bool, err error) bool {
	if err != nil {
		panic(fmt.Sprintf("capdag: every MediaUrn has the media prefix: %v", err))
	}
	return match
}

// Accepts checks if this MediaUrn (pattern/handler) accepts the given instance (request).
// Uses TaggedUrn.Accepts semantics: pattern accepts instance if instance satisfies pattern's constraints.
func (m *MediaUrn) Accepts(instance *MediaUrn) bool {
	a, b := m.comparable("Accepts", instance)
	return mediaAnswer(a.Accepts(b))
}

// ConformsTo checks if this MediaUrn (instance) conforms to the given pattern's constraints.
// Equivalent to pattern.Accepts(self).
func (m *MediaUrn) ConformsTo(pattern *MediaUrn) bool {
	a, b := m.comparable("ConformsTo", pattern)
	return mediaAnswer(a.ConformsTo(b))
}

// Meets reports whether this media type and other COULD describe the same
// value: not a guarantee (ConformsTo), and not excluded. `media:ext` meets
// `media:document;ext=pdf`; `media:document;ext=pdf` does not meet `media:ext=png`.
func (m *MediaUrn) Meets(other *MediaUrn) bool {
	a, b := m.comparable("Meets", other)
	return mediaAnswer(a.Meets(b))
}

// Satisfies reports whether a VALUE whose media this is satisfies the type
// pattern.
//
// ConformsTo compares two types, and a type that does not mention a key says
// nothing about it. A value that exists is complete: the tags it does not have,
// it does not have. Use this where the receiver is the media of actual data — a
// stream that arrived, an output that was produced.
func (m *MediaUrn) Satisfies(pattern *MediaUrn) bool {
	a, b := m.comparable("Satisfies", pattern)
	return mediaAnswer(a.Satisfies(b))
}

// WithinComplete reports whether this media URN, read complete, lies inside
// output read complete: both sides say everything they hold, so a tag output
// does not mention is one it does not give. A label stated for an output other
// than a cap's main one is held to this: media:enc=utf8;fmt=json;record is not
// inside media:enc=utf8;fmt=json, and is inside media:enc=utf8;fmt=json;?record.
// Decided by the proved model (CapDAG.Exec.withinComplete).
func (m *MediaUrn) WithinComplete(output *MediaUrn) bool {
	a, b := m.comparable("WithinComplete", output)
	return decided(capformal.WithinComplete(a.Formal(), b.Formal()))
}

// MaySatisfy reports whether a value whose media this is COULD satisfy pattern.
func (m *MediaUrn) MaySatisfy(pattern *MediaUrn) bool {
	a, b := m.comparable("MaySatisfy", pattern)
	return mediaAnswer(a.MaySatisfy(b))
}

// IsComparable checks if two media URNs are comparable in the order-theoretic sense.
// Two URNs are comparable if either one accepts (subsumes) the other.
// Use for discovery/validation: are they on the same specialization chain?
func (m *MediaUrn) IsComparable(other *MediaUrn) bool {
	m.comparable("IsComparable", other)
	return m.Accepts(other) || other.Accepts(m)
}

// IsEquivalent checks if two media URNs are equivalent in the order-theoretic sense.
// Two URNs are equivalent if each accepts (subsumes) the other.
// This means they have the same tag set (order-independent equality).
// Use for exact stream matching.
func (m *MediaUrn) IsEquivalent(other *MediaUrn) bool {
	m.comparable("IsEquivalent", other)
	return m.Accepts(other) && other.Accepts(m)
}

// StructuralCmp is the structural order of two media URNs, read from what they
// say and never from their text: the scheme, then the tags in key order, each
// by its key, then by its constraint's form in the truth table's order (`?k`,
// `k?=…`, `k=…|!`, `k`, `k!=…`, `k=…`, `!k`), then by its values as a sorted
// set; a URN whose tags are the beginning of another's stands first. It is -1,
// 0 or 1, decided by the proved model (Detect.mediaOrder), whose mediaOrder_eq
// says two URNs it puts in one place are equivalent. Where media types are
// listed in a fixed order, they are put in this one.
func (m *MediaUrn) StructuralCmp(other *MediaUrn) int {
	m.comparable("StructuralCmp", other)
	switch decided(capformal.MediaOrder(m.inner.Formal(), other.inner.Formal())).(type) {
	case capformal.OrderingLt:
		return -1
	case capformal.OrderingEq:
		return 0
	default:
		return 1
	}
}

// Equals checks if two MediaUrns are semantically equal
func (m *MediaUrn) Equals(other *MediaUrn) bool {
	if m == nil || other == nil {
		return m == other
	}
	if m.inner == nil || other.inner == nil {
		return m.inner == other.inner
	}
	return m.inner.Equals(other.inner)
}

// Compare returns -1, 0, or 1 for structural ordering of two MediaUrns.
func (m *MediaUrn) Compare(other *MediaUrn) int {
	if m == nil && other == nil {
		return 0
	}
	if m == nil {
		return -1
	}
	if other == nil {
		return 1
	}
	return m.inner.Compare(other.inner)
}

// Specificity returns the specificity score (number of tags)
func (m *MediaUrn) Specificity() int {
	if m.inner == nil {
		return 0
	}
	return m.inner.Specificity()
}

// Formal is this URN on the proved model's side: what a function of the
// model's generated package (package formal) takes for a media URN.
func (m *MediaUrn) Formal() taggedformal.Wf {
	return m.inner.Formal()
}

// TagCount returns the raw number of tags (not weighted by type).
// This matches Rust's in_media.inner().tags.len() used in CapUrn specificity scoring.
func (m *MediaUrn) TagCount() int {
	if m.inner == nil {
		return 0
	}
	return len(m.inner.AllTags())
}

// MarshalJSON implements json.Marshaler
func (m *MediaUrn) MarshalJSON() ([]byte, error) {
	if m.inner == nil {
		return json.Marshal("")
	}
	return json.Marshal(m.inner.String())
}

// UnmarshalJSON implements json.Unmarshaler
func (m *MediaUrn) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}

	if s == "" {
		m.inner = nil
		return nil
	}

	urn, err := NewMediaUrnFromString(s)
	if err != nil {
		return err
	}

	m.inner = urn.inner
	return nil
}

// Helper functions for common media URN operations

// =========================================================================
// CARDINALITY (list marker)
// =========================================================================

// IsList returns true if this media URN describes a list data format (has `list` marker tag).
// This is a semantic check about the data format, NOT about input cardinality or shape.
// A cap with a list output declares the data it produces is a list; it does not imply
// the cap takes multiple inputs or processes items individually.
func (m *MediaUrn) IsList() bool {
	return m.hasMarkerTag("list")
}

// IsScalar returns true if this media URN describes a scalar data format (no `list` marker).
// This is a semantic check about the data format, NOT about input cardinality or shape.
// Scalar is the default cardinality — absence of the `list` marker means the data is a single value.
func (m *MediaUrn) IsScalar() bool {
	return !m.hasMarkerTag("list")
}

// =========================================================================
// STRUCTURE (record marker)
// =========================================================================

// IsRecord returns true if this media is a record (has `record` marker tag).
// A record has internal key-value structure (e.g., JSON object).
func (m *MediaUrn) IsRecord() bool {
	return m.hasMarkerTag("record")
}

// IsOpaque returns true if this media is opaque (no `record` marker).
// Opaque is the default structure - no internal fields recognized.
func (m *MediaUrn) IsOpaque() bool {
	return !m.hasMarkerTag("record")
}

// IsStructured returns true for record data (has internal structure).
// For list detection, use IsList separately.
func (m *MediaUrn) IsStructured() bool {
	return m.IsRecord()
}

// WithTag creates a new MediaUrn with a tag added or replaced; the key must be an
// identifier and the constraint one a URN can write.
func (m *MediaUrn) WithTag(key string, constraint taggedurn.Constraint) (*MediaUrn, error) {
	if m.inner == nil {
		panic("capdag: WithTag on a MediaUrn that was never made")
	}
	tagged, err := m.inner.WithTag(key, constraint)
	if err != nil {
		return nil, err
	}
	return NewMediaUrnFromString(tagged.String())
}

// WithoutTag creates a new MediaUrn without a specific tag.
func (m *MediaUrn) WithoutTag(key string) *MediaUrn {
	if m.inner == nil {
		return m
	}
	return &MediaUrn{inner: m.inner.WithoutTag(key)}
}

// ReferenceBase is the base of this URN written as a reference: the URN
// without every tag that lets its key be absent (`!k`, `?k`, `k?=v`,
// `k=a|b|!`). Such a tag does not name only values — `!k` says the dim has
// none, `?k` leaves it open — so it refines a published type rather than
// naming another: `media:enc=utf8;fmt=json;!ext` and
// `media:enc=utf8;fmt=json;?list;?record` both have the base
// `media:enc=utf8;fmt=json`. Which tags go is decided from the parsed
// constraint by tagged-urn's model (TaggedUrn.AdmitsAbsence).
//
// The base is what the reference's shapes are cut from, not a definition: the
// reference resolves to the published definition of each of the base's Splits,
// so a base naming a set of values (`media:enc=utf8;text=prose|pip-requirements`)
// resolves to one definition for each value.
func (m *MediaUrn) ReferenceBase() *MediaUrn {
	base := m.inner
	for key := range m.inner.AllTags() {
		if m.inner.AdmitsAbsence(key) {
			base = base.WithoutTag(key)
		}
	}
	return &MediaUrn{inner: base}
}

// LeastUpperBound is the most specific media type every one of urns conforms
// to: their common denominator, as a gather's element type or the meeting point
// where branches of different media converge.
//
// Made by tagged-urn's proved model (taggedurn.LeastUpperBound): key by key, the
// bound allows exactly the states some input allows, and a key some input
// allows every state of is left out.
//
//   - [media:document;ext=pdf, media:ext=png;image] -> media:ext=pdf|png
//   - [media:ext=png, media:ext!=pdf] -> media:ext!=pdf (one holds the other)
//   - [media:enc=utf8;fmt=json;list, media:enc=utf8;fmt=json] -> media:enc=utf8;fmt=json
//   - no inputs -> media:
func LeastUpperBound(urns []*MediaUrn) *MediaUrn {
	tagged := make([]*taggedurn.TaggedUrn, 0, len(urns))
	for _, u := range urns {
		if u == nil || u.inner == nil {
			panic("capdag: the bound of a MediaUrn that was never made")
		}
		tagged = append(tagged, u.inner)
	}
	bound, err := taggedurn.LeastUpperBound("media", tagged)
	if err != nil {
		panic(fmt.Sprintf("capdag: the bound of media URNs: %v", err))
	}
	return &MediaUrn{inner: bound}
}

// Splits is the shapes this media type may have: at every key it writes,
// absence apart from presence, and each value of a finite set apart from the
// others; a key allowing every value but some stays whole. Read complete, the
// parts hold exactly what this type holds.
//
//   - media:enc=utf8;fmt=json;?list -> media:enc=utf8;fmt=json;!list, media:enc=utf8;fmt=json;list
//   - media:ext=jpeg|png;image -> media:ext=jpeg;image, media:ext=png;image
func (m *MediaUrn) Splits() []*MediaUrn {
	parts := decided(capformal.Splits(m.inner.Formal()))
	out := make([]*MediaUrn, 0, len(parts))
	for _, part := range parts {
		out = append(out, mediaFromFormal(part))
	}
	return out
}

// EndsOn is the bookends a node of this type ends on: for each of its parts
// (Splits), the first of bookends that is the same as the part read complete;
// false when some part is none of them. A route reaching a node that ends on
// bookends may give a file of any of them.
func (m *MediaUrn) EndsOn(bookends []*MediaUrn) ([]*MediaUrn, bool) {
	handles := make([]taggedformal.Wf, 0, len(bookends))
	for _, b := range bookends {
		handles = append(handles, b.inner.Formal())
	}
	ends := decided(capformal.EndsOn(handles, m.inner.Formal()))
	if !ends.Valid {
		return nil, false
	}
	out := make([]*MediaUrn, 0, len(ends.Value))
	for _, end := range ends.Value {
		out = append(out, mediaFromFormal(end))
	}
	return out, true
}

// HoldsFile reports whether some file type of bookends, read complete, is
// inside this type, read open: a target one is inside is reached only by what
// a route gives. Decided by the proved model (CapDAG.Exec.targetHoldsFile).
func (m *MediaUrn) HoldsFile(bookends []*MediaUrn) bool {
	handles := make([]taggedformal.Wf, 0, len(bookends))
	for _, b := range bookends {
		handles = append(handles, b.inner.Formal())
	}
	return decided(capformal.TargetHoldsFile(handles, m.inner.Formal()))
}

// mediaFromFormal is a media URN the generated model gave back for media URNs
// it was handed.
func mediaFromFormal(w taggedformal.Wf) *MediaUrn {
	tagged, err := taggedurn.NewTaggedUrnFromFormal(w)
	if err != nil {
		panic(fmt.Sprintf("capdag: the model gave back a URN that is not well-formed: %v", err))
	}
	return &MediaUrn{inner: tagged}
}

// =========================================================================
// HELPER: Check for marker tag presence
// =========================================================================

// hasMarkerTag reports whether tagName is present as a marker (written as just
// the key).
func (m *MediaUrn) hasMarkerTag(tagName string) bool {
	if m.inner == nil {
		return false
	}
	return m.inner.HasMarkerTag(tagName)
}

// HasMarkerTag reports whether tagName is present as a marker (written as just
// the key). This is the exported version of hasMarkerTag.
func (m *MediaUrn) HasMarkerTag(tagName string) bool {
	return m.hasMarkerTag(tagName)
}

// IsImage returns true if this has the "image" marker tag
func (m *MediaUrn) IsImage() bool {
	return m.hasMarkerTag("image")
}

// IsAudio returns true if this has the "audio" marker tag
func (m *MediaUrn) IsAudio() bool {
	return m.hasMarkerTag("audio")
}

// IsVideo returns true if this has the "video" marker tag
func (m *MediaUrn) IsVideo() bool {
	return m.hasMarkerTag("video")
}

// IsNumeric returns true if this has the "numeric" marker tag
func (m *MediaUrn) IsNumeric() bool {
	return m.hasMarkerTag("numeric")
}

// IsBool returns true if this has the "bool" marker tag
func (m *MediaUrn) IsBool() bool {
	return m.hasMarkerTag("bool")
}

// IsFilePath returns true if this URN specializes `media:file-path`.
//
// There is a single file-path media URN; cardinality (single file vs many
// files) is carried on the wire via is_sequence, not via URN tags. Callers
// deciding scalar-vs-sequence must look at the arg definition's is_sequence
// flag instead.
func (m *MediaUrn) IsFilePath() bool {
	return m.hasMarkerTag("file-path")
}

// IsLiveFeed returns true if this URN carries the `live` marker tag — a
// live-feed REFERENCE (13.2 §Reference Media): the arg value is a selector
// record the runtime resolves into an unbounded content stream via a
// registered provider, the same transport-resolution family as
// `media:file-path`. This is the canonical membership predicate for that
// family; callers must not test the `live` tag themselves.
func (m *MediaUrn) IsLiveFeed() bool {
	return m.hasMarkerTag("live")
}

// GetExtension returns the extension this media names exactly (ext=pdf gives
// "pdf"), and whether it names one.
func (m *MediaUrn) GetExtension() (string, bool) {
	return m.ExactValue("ext")
}

// Built-in media URN constructors matching Rust

// MediaUrnVoid creates a void media URN
func MediaUrnVoid() *MediaUrn {
	m, _ := NewMediaUrnFromString(standard.MediaVoid)
	return m
}

// MediaUrnString creates a string media URN
func MediaUrnString() *MediaUrn {
	m, _ := NewMediaUrnFromString(standard.MediaString)
	return m
}

// MediaUrnBytes creates the top media URN (no constraints — opaque bytes)
func MediaUrnBytes() *MediaUrn {
	m, _ := NewMediaUrnFromString(standard.MediaIdentity)
	return m
}

// MediaUrnObject creates an object media URN
func MediaUrnObject() *MediaUrn {
	m, _ := NewMediaUrnFromString(standard.MediaObject)
	return m
}

// MediaUrnInteger creates an integer media URN
func MediaUrnInteger() *MediaUrn {
	m, _ := NewMediaUrnFromString(standard.MediaInteger)
	return m
}

// MediaUrnNumber creates a number media URN
func MediaUrnNumber() *MediaUrn {
	m, _ := NewMediaUrnFromString(standard.MediaNumber)
	return m
}

// MediaUrnBoolean creates a boolean media URN
func MediaUrnBoolean() *MediaUrn {
	m, _ := NewMediaUrnFromString(standard.MediaBoolean)
	return m
}

// FileMediaUrnForExt builds a bare file media URN for the given file extension —
// a file of the given type with no content-format or encoding claim
// (e.g. media:document;ext=pdf). Extension() resolves correctly off the keyed ext= axis.
func FileMediaUrnForExt(ext string) string {
	return fmt.Sprintf("media:ext=%s", ext)
}

// PlainTextExtensions are the file extensions whose content is prose — text
// written to be read rather than code, markup or data to be parsed. A UTF-8
// file of one of these types carries `text=prose`, as the fabric's `text` dim
// declares (a `.txt` is prose by presumption; its bytes may prove it pip
// requirements instead).
var PlainTextExtensions = []string{"txt", "md", "rst", "asciidoc", "org", "log"}

// TextMediaUrnForExt builds a UTF-8 text file media URN with the given file
// extension (media:enc=utf8;ext=html); a prose type is plain text besides
// (media:enc=utf8;ext=md;text=prose).
func TextMediaUrnForExt(ext string) string {
	for _, prose := range PlainTextExtensions {
		if ext == prose {
			return fmt.Sprintf("media:enc=utf8;ext=%s;text=prose", ext)
		}
	}
	return fmt.Sprintf("media:enc=utf8;ext=%s", ext)
}

// ImageMediaUrnForExt builds an image media URN with the given file extension.
func ImageMediaUrnForExt(ext string) string {
	return fmt.Sprintf("media:ext=%s;image", ext)
}

// AudioMediaUrnForExt builds an audio media URN with the given file extension.
func AudioMediaUrnForExt(ext string) string {
	return fmt.Sprintf("media:audio;ext=%s", ext)
}
