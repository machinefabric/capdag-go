// Package capdag provides MediaDef parsing and media URN resolution
//
// Media URNs reference media type definitions in the media_defs array.
// Format: `media:<type>` with optional tags.
//
// Examples:
// - `media:enc=utf8`
// - `media:document;ext=pdf`
//
// MediaDef is always a structured object - NO string form parsing.
package media

import (
	"errors"
	"fmt"
	"strings"

	"github.com/machinefabric/capdag-go/urn"
	taggedurn "github.com/machinefabric/tagged-urn-go"
)

// Built-in media URN constants with coercion tags
const (
	MediaVoid     = "media:void"
	MediaString   = "media:enc=utf8"
	MediaInteger  = "media:integer;numeric"
	MediaNumber   = "media:numeric"
	MediaBoolean  = "media:bool"
	MediaObject   = "media:record"
	MediaIdentity = "media:"
	// List types
	MediaList        = "media:list"
	MediaStringList  = "media:enc=utf8;list"
	MediaIntegerList = "media:integer;list;numeric"
	MediaNumberList  = "media:list;numeric"
	MediaBooleanList = "media:bool;list"
	MediaObjectList  = "media:list;record"
	// Semantic content types
	MediaImage    = "media:image"
	MediaAudio    = "media:audio"
	MediaVideo    = "media:video"
	MediaDocument = "media:document"
	// Document types (PRIMARY naming - type IS the format)
	MediaPdf  = "media:document;ext=pdf"
	MediaEpub = "media:document;ext=epub"
	// Text format types (PRIMARY naming - type IS the format)
	MediaMd         = "media:enc=utf8;ext=md;text=prose"
	MediaTxt        = "media:enc=utf8;ext=txt;text=prose"
	MediaRst        = "media:enc=utf8;ext=rst;text=prose"
	MediaLog        = "media:enc=utf8;ext=log;text=prose"
	MediaHtml       = "media:enc=utf8;ext=html"
	MediaXml        = "media:enc=utf8;ext=xml"
	MediaJson       = "media:enc=utf8;fmt=json;record"
	MediaJsonSchema = "media:enc=utf8;fmt=json;json-schema;record"
	MediaYaml       = "media:enc=utf8;fmt=yaml;record"
	// Semantic input types
	MediaModelSpec = "media:enc=utf8;model-spec"
	MediaModelRepo = "media:enc=utf8;fmt=json;model-repo;record"
	// File path type — single URN; cardinality lives on is_sequence.
	MediaFilePath = "media:enc=utf8;file-path"
	// Semantic output types
	MediaModelDim     = "media:integer;model-dim;numeric"
	MediaDecision     = "media:decision;enc=utf8;fmt=json;record"
	MediaTextablePage = "media:enc=utf8;page;text=prose"
	// MediaPlainText is prose — UTF-8 text written to be read; what the
	// caps that read text as language take.
	MediaPlainText = "media:enc=utf8;text=prose"
	// Semantic output types for model operations
	MediaAvailabilityOutput = "media:enc=utf8;fmt=json;model-availability;record"
	MediaPathOutput         = "media:enc=utf8;fmt=json;model-path;record"
)

// Profile URL constants
const (
	SchemaBase       = "https://capdag.com/schema"
	ProfileStr       = "https://capdag.com/schema/str"
	ProfileInt       = "https://capdag.com/schema/int"
	ProfileNum       = "https://capdag.com/schema/num"
	ProfileBool      = "https://capdag.com/schema/bool"
	ProfileObj       = "https://capdag.com/schema/obj"
	ProfileStrArray  = "https://capdag.com/schema/str-array"
	ProfileIntArray  = "https://capdag.com/schema/int-array"
	ProfileNumArray  = "https://capdag.com/schema/num-array"
	ProfileBoolArray = "https://capdag.com/schema/bool-array"
	ProfileObjArray  = "https://capdag.com/schema/obj-array"
	ProfileVoid      = "https://capdag.com/schema/void"
	// Semantic content type profiles
	ProfileImage = "https://capdag.com/schema/image"
	ProfileAudio = "https://capdag.com/schema/audio"
	ProfileVideo = "https://capdag.com/schema/video"
	ProfileText  = "https://capdag.com/schema/text"
	// Document type profiles (PRIMARY naming)
	ProfilePdf  = "https://capdag.com/schema/pdf"
	ProfileEpub = "https://capdag.com/schema/epub"
	// Text format type profiles (PRIMARY naming)
	ProfileMd   = "https://capdag.com/schema/md"
	ProfileTxt  = "https://capdag.com/schema/txt"
	ProfileRst  = "https://capdag.com/schema/rst"
	ProfileLog  = "https://capdag.com/schema/log"
	ProfileHtml = "https://capdag.com/schema/html"
	ProfileXml  = "https://capdag.com/schema/xml"
	ProfileJson = "https://capdag.com/schema/json"
	ProfileYaml = "https://capdag.com/schema/yaml"
)

// GetProfileURL returns a profile URL for the given profile name
//
// Example:
//
//	url := GetProfileURL("str") // Returns "https://capdag.com/schema/str"
func GetProfileURL(profileName string) string {
	return SchemaBase + "/" + profileName
}

// MediaDef represents a media definition - always a structured object
// The Urn field identifies the media def within a cap's media_defs array
type MediaDef struct {
	Urn         string      `json:"urn"`
	MediaType   string      `json:"media_type"`
	ProfileURI  string      `json:"profile_uri,omitempty"`
	Schema      interface{} `json:"schema,omitempty"`
	Title       string      `json:"title,omitempty"`
	Description string      `json:"description,omitempty"`
	// Documentation is only what is specific to this media def: what the dims
	// it was built from mean is documented with each dim (see Dims).
	Documentation *string `json:"documentation,omitempty"`
	// Dims are the dims this media def was built from, and the value chosen
	// from each, in the order its source references them. Each dim is
	// published on its own (FabricRegistry.GetDim); a reader shows its
	// documentation beside Documentation. Empty when built from no dim.
	Dims       []DimRef               `json:"dims,omitempty"`
	Validation *MediaValidation       `json:"validation,omitempty"`
	Metadata   map[string]interface{} `json:"metadata,omitempty"`
	Extensions []string               `json:"extensions,omitempty"`
}

// ToStored converts a MediaDef to a StoredMediaDef for use in the
// FabricRegistry. They have the same shape; this is a typed conversion.
func (m MediaDef) ToStored() StoredMediaDef {
	return StoredMediaDef{
		Urn:           m.Urn,
		MediaType:     m.MediaType,
		Title:         m.Title,
		ProfileURI:    m.ProfileURI,
		Schema:        m.Schema,
		Description:   m.Description,
		Documentation: m.Documentation,
		Dims:          m.Dims,
		Validation:    m.Validation,
		Metadata:      m.Metadata,
		Extensions:    m.Extensions,
	}
}

// NewMediaDef creates a media def def with required fields
func NewMediaDef(urn, mediaType, profileURI string) MediaDef {
	return MediaDef{
		Urn:        urn,
		MediaType:  mediaType,
		ProfileURI: profileURI,
	}
}

// GetDocumentation returns the long-form markdown documentation, if any.
func (m *MediaDef) GetDocumentation() *string { return m.Documentation }

// SetDocumentation sets the long-form markdown documentation.
func (m *MediaDef) SetDocumentation(doc string) { m.Documentation = &doc }

// ClearDocumentation clears the long-form markdown documentation.
func (m *MediaDef) ClearDocumentation() { m.Documentation = nil }

// NewMediaDefWithTitle creates a media def def with title
func NewMediaDefWithTitle(urn, mediaType, profileURI, title string) MediaDef {
	return MediaDef{
		Urn:        urn,
		MediaType:  mediaType,
		ProfileURI: profileURI,
		Title:      title,
	}
}

// NewMediaDefWithSchema creates a media def def with schema
func NewMediaDefWithSchema(urn, mediaType, profileURI string, schema interface{}) MediaDef {
	return MediaDef{
		Urn:        urn,
		MediaType:  mediaType,
		ProfileURI: profileURI,
		Schema:     schema,
	}
}

// ResolvedMediaDef is a published media definition, as a lookup of a media
// URN gives it (ResolveMediaUrn gives one for each shape of the URN's base).
type ResolvedMediaDef struct {
	// SpecID is the URN of the definition: the shape it was resolved for.
	SpecID      string
	MediaType   string
	ProfileURI  string
	Schema      interface{}
	Title       string
	Description string
	// Documentation is only what is specific to the media def.
	Documentation *string
	// Dims are the dims the media def was built from, and the value chosen
	// from each.
	Dims       []DimRef
	Validation *MediaValidation
	// Metadata contains arbitrary key-value pairs for display/categorization
	Metadata map[string]interface{}
	// Extensions are the file extensions for storing this media type (e.g., ["pdf"], ["jpg", "jpeg"])
	Extensions []string
}

// IsRecord returns true if record marker tag is present (has internal key-value structure).
func (r *ResolvedMediaDef) IsRecord() bool {
	return HasMediaUrnMarkerTag(r.SpecID, "record")
}

// IsOpaque returns true if no record marker is present (opaque = default structure).
func (r *ResolvedMediaDef) IsOpaque() bool {
	return !r.IsRecord()
}

// IsScalar returns true if no list marker is present (scalar = default cardinality).
func (r *ResolvedMediaDef) IsScalar() bool {
	return !r.IsList()
}

// IsList returns true if list marker tag is present (array/list cardinality).
func (r *ResolvedMediaDef) IsList() bool {
	return HasMediaUrnMarkerTag(r.SpecID, "list")
}

// IsJSON returns true if the content serialization format is JSON (`fmt=json`).
// Note: This checks for JSON representation specifically, not record structure (use IsRecord for that).
func (r *ResolvedMediaDef) IsJSON() bool {
	return HasMediaUrnTagValue(r.SpecID, "fmt", "json")
}

// IsStructured returns true if this represents structured data (has record marker).
// Structured data has internal key-value fields that can be accessed.
// Note: This does NOT check for the explicit `json` tag - use IsJSON() for that.
func (r *ResolvedMediaDef) IsStructured() bool {
	return r.IsRecord()
}

// HasEncoding returns true if the media guarantees a character encoding: it
// conforms to `media:enc` (enc=utf8 and enc do; ?enc and !enc do not). This is
// the positive test for "is this value text-representable" — there is no
// `textable` coercion marker and no separate binary/text axis; text is
// identified by an encoding.
func (r *ResolvedMediaDef) HasEncoding() bool {
	if r.SpecID == "" {
		panic("HasEncoding called with empty media URN - this indicates the MediaDef was not resolved via ResolveMediaUrn")
	}
	parsed, err := taggedurn.NewTaggedUrnFromString(r.SpecID)
	if err != nil {
		panic(fmt.Sprintf("Failed to parse media URN '%s': %v - this indicates invalid data", r.SpecID, err))
	}
	anyEncoding, err := taggedurn.NewTaggedUrnFromString("media:enc")
	if err != nil {
		panic(fmt.Sprintf("media:enc is a media URN: %v", err))
	}
	encoded, err := parsed.ConformsTo(anyEncoding)
	if err != nil {
		panic(fmt.Sprintf("media URN '%s' does not compare with media:enc: %v", r.SpecID, err))
	}
	return encoded
}

// IsImage returns true if the "image" marker tag is present in the source media URN.
func (r *ResolvedMediaDef) IsImage() bool {
	return HasMediaUrnMarkerTag(r.SpecID, "image")
}

// IsAudio returns true if the "audio" marker tag is present in the source media URN.
func (r *ResolvedMediaDef) IsAudio() bool {
	return HasMediaUrnMarkerTag(r.SpecID, "audio")
}

// IsVideo returns true if the "video" marker tag is present in the source media URN.
func (r *ResolvedMediaDef) IsVideo() bool {
	return HasMediaUrnMarkerTag(r.SpecID, "video")
}

// IsNumeric returns true if the "numeric" marker tag is present in the source media URN.
func (r *ResolvedMediaDef) IsNumeric() bool {
	return HasMediaUrnMarkerTag(r.SpecID, "numeric")
}

// IsBool returns true if the "bool" marker tag is present in the source media URN.
func (r *ResolvedMediaDef) IsBool() bool {
	return HasMediaUrnMarkerTag(r.SpecID, "bool")
}

// HasMediaUrnTagValue checks if a media URN has a tag with a specific value (e.g., record).
// Uses tagged-urn parsing for proper tag detection.
// Requires a valid, non-empty media URN - panics otherwise.
func HasMediaUrnTagValue(mediaUrn, tagKey, tagValue string) bool {
	if mediaUrn == "" {
		panic("HasMediaUrnTagValue called with empty mediaUrn - this indicates the MediaDef was not resolved via ResolveMediaUrn")
	}
	parsed, err := taggedurn.NewTaggedUrnFromString(mediaUrn)
	if err != nil {
		panic(fmt.Sprintf("Failed to parse media URN '%s': %v - this indicates invalid data", mediaUrn, err))
	}
	return parsed.HasTag(tagKey, tagValue)
}

// HasMediaUrnMarkerTag checks if a media URN has a marker tag (written as just the key).
// Marker tags are used for boolean flags like `list` and `record`.
// Uses tagged-urn parsing for proper tag detection.
// Requires a valid, non-empty media URN - panics otherwise.
func HasMediaUrnMarkerTag(mediaUrn, tagName string) bool {
	if mediaUrn == "" {
		panic("HasMediaUrnMarkerTag called with empty mediaUrn - this indicates the MediaDef was not resolved via ResolveMediaUrn")
	}
	parsed, err := taggedurn.NewTaggedUrnFromString(mediaUrn)
	if err != nil {
		panic(fmt.Sprintf("Failed to parse media URN '%s': %v - this indicates invalid data", mediaUrn, err))
	}
	return parsed.HasMarkerTag(tagName)
}

// PrimaryType returns the primary type (e.g., "image" from "image/png")
func (r *ResolvedMediaDef) PrimaryType() string {
	parts := strings.SplitN(r.MediaType, "/", 2)
	return parts[0]
}

// Subtype returns the subtype (e.g., "png" from "image/png")
func (r *ResolvedMediaDef) Subtype() string {
	parts := strings.SplitN(r.MediaType, "/", 2)
	if len(parts) > 1 {
		return parts[1]
	}
	return ""
}

// String returns the canonical string representation
func (r *ResolvedMediaDef) String() string {
	if r.ProfileURI != "" {
		return fmt.Sprintf("%s; profile=%s", r.MediaType, r.ProfileURI)
	}
	return r.MediaType
}

// MediaDefErrorKind says what kind of failure a MediaDefError is.
type MediaDefErrorKind string

const (
	// MediaDefUnresolvable: the registry holds no definition of Shape, a
	// shape of the base of MediaUrn; Err is the registry's account.
	MediaDefUnresolvable MediaDefErrorKind = "unresolvable_media_urn"
	// MediaDefMalformed: MediaUrn does not parse; Err says why.
	MediaDefMalformed MediaDefErrorKind = "malformed_media_urn"
	// MediaDefUnavailable: the registry holds the definition and it could not
	// be had from it: its fetch was refused or got no answer. Err is the
	// registry's account.
	MediaDefUnavailable MediaDefErrorKind = "unavailable"
	// MediaDefDuplicate: MediaUrn appears more than once in a media_defs array.
	MediaDefDuplicate MediaDefErrorKind = "duplicate_media_urn"
	// MediaDefAliasName: an alias name is not one (Message says why).
	MediaDefAliasName MediaDefErrorKind = "alias_name"
)

// MediaDefError is a failure of a media def operation: Kind says which.
type MediaDefError struct {
	Kind MediaDefErrorKind
	// MediaUrn is the media URN the failure is about, as it was given.
	MediaUrn string
	// Shape is the shape of MediaUrn's base the registry holds no definition
	// of, for MediaDefUnresolvable.
	Shape   string
	Message string
	// Err is the account of the failure: the registry's, for
	// MediaDefUnresolvable and MediaDefUnavailable; the parser's, for
	// MediaDefMalformed.
	Err error
}

func (e *MediaDefError) Error() string {
	return e.Message
}

// Unwrap is the account of the failure.
func (e *MediaDefError) Unwrap() error { return e.Err }

// Absence is implemented by an error a MediaDefSource gives that can say
// whether it is the source's answer that it holds no definition of what was
// asked (HoldsNone), rather than a failure to ask it: a refused fetch, or one
// that got no answer.
type Absence interface {
	HoldsNone() bool
}

// HoldsNone reports whether err, an error a MediaDefSource gave, is its answer
// that it holds no such definition: the first error in err's chain that is an
// Absence says so. An error with no Absence in its chain is not that answer.
func HoldsNone(err error) bool {
	var absence Absence
	return errors.As(err, &absence) && absence.HoldsNone()
}

// NewDuplicateMediaUrnError creates an error for duplicate URNs in media_defs
func NewDuplicateMediaUrnError(mediaUrn string) error {
	return &MediaDefError{
		Kind:     MediaDefDuplicate,
		MediaUrn: mediaUrn,
		Message:  fmt.Sprintf("duplicate media URN '%s' in media_defs array", mediaUrn),
	}
}

// ValidateNoMediaDefDuplicates checks for duplicate URNs in the media_defs array
func ValidateNoMediaDefDuplicates(mediaDefs []MediaDef) error {
	seen := make(map[string]bool)
	for _, spec := range mediaDefs {
		if seen[spec.Urn] {
			return NewDuplicateMediaUrnError(spec.Urn)
		}
		seen[spec.Urn] = true
	}
	return nil
}

// ResolveMediaUrn resolves a media URN a cap names to the definitions it is
// held with: the definition of each shape of its base, in the shapes' order.
//
// This is the single resolution path for every lookup of a cap's media URN.
// The base sets aside every tag that lets its key be absent (`!k`, `?k`,
// `k=a|b|!`), and a base naming a set of values at a key names one kind for
// each value, so `media:enc=utf8;text=prose|pip-requirements;!ext` resolves to
// the prose definition and the pip requirements definition, and a URN naming
// one kind to its one definition. Each ResolvedMediaDef carries its
// definition's URN. A value of the URN is a value of some one of them.
//
// The definitions come from the registry's in-memory and disk cache, or are
// fetched from the registry (blocked by its offline flag if set).
//
// Errors: a *MediaDefError whose Kind is MediaDefUnresolvable names the shape
// the registry holds no definition of, MediaDefUnavailable says why a
// definition it holds could not be fetched, and MediaDefMalformed that the URN
// does not parse.
func ResolveMediaUrn(mediaUrn string, registry MediaDefSource) ([]*ResolvedMediaDef, error) {
	if registry == nil {
		panic(fmt.Sprintf("ResolveMediaUrn('%s') was given no registry", mediaUrn))
	}
	parsed, err := urn.NewMediaUrnFromString(mediaUrn)
	if err != nil {
		return nil, &MediaDefError{
			Kind:     MediaDefMalformed,
			MediaUrn: mediaUrn,
			Message:  fmt.Sprintf("media URN '%s' does not parse: %v", mediaUrn, err),
			Err:      err,
		}
	}
	var definitions []*ResolvedMediaDef
	for _, shape := range parsed.ReferenceBase().Splits() {
		shapeText := shape.String()
		// The registry's own error says whether it holds no such definition
		// or could not be asked (a refused fetch, one that got no answer); it
		// is carried as it is, never read as "not found".
		stored, err := registry.GetMediaDef(shapeText)
		if err != nil {
			if HoldsNone(err) {
				return nil, &MediaDefError{
					Kind:     MediaDefUnresolvable,
					MediaUrn: mediaUrn,
					Shape:    shapeText,
					Message:  fmt.Sprintf("media URN '%s' has no definition of its shape '%s': %v", mediaUrn, shapeText, err),
					Err:      err,
				}
			}
			return nil, &MediaDefError{
				Kind:     MediaDefUnavailable,
				MediaUrn: mediaUrn,
				Message:  fmt.Sprintf("media URN '%s' could not be had from the registry: %v", mediaUrn, err),
				Err:      err,
			}
		}
		definitions = append(definitions, stored.Resolved())
	}
	return definitions, nil
}

// Resolved is the definition as a lookup of a media URN gives it.
func (s *StoredMediaDef) Resolved() *ResolvedMediaDef {
	return &ResolvedMediaDef{
		SpecID:        s.Urn,
		MediaType:     s.MediaType,
		ProfileURI:    s.ProfileURI,
		Schema:        s.Schema,
		Title:         s.Title,
		Description:   s.Description,
		Documentation: s.Documentation,
		Dims:          s.Dims,
		Validation:    s.Validation,
		Metadata:      s.Metadata,
		Extensions:    s.Extensions,
	}
}
