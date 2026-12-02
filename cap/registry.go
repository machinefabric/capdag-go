package cap

import (
	"fmt"

	"github.com/machinefabric/capdag-go/media"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
)

// RegistryCapResponse represents the per-cap JSON body served at
// /caps/<sha256>/<version>. The wire shape is the flattened cap entry
// (cap.schema.json); the fields the registry derives for readers that hold
// no Cap (urn_tags, in_spec, out_spec, in_media_title, out_media_title) and
// the ones the Go Cap does not carry (registered_by, documentation) are
// ignored by Go's JSON unmarshaller.
type RegistryCapResponse struct {
	Urn            string  `json:"urn"` // URN in canonical string format
	Title          string  `json:"title"`
	Version        uint32  `json:"version"`
	CapDescription *string `json:"cap_description,omitempty"`
	// Dims are the dims the cap was built from (see Cap.Dims). Each entry
	// refuses keys it does not know.
	Dims       []media.DimRef    `json:"dims,omitempty"`
	Metadata   map[string]string `json:"metadata"`
	Aliases    []string          `json:"aliases"`
	IsAbstract bool              `json:"abstract,omitempty"`
	Args       []CapArg          `json:"args,omitempty"`
	Outputs    []CapOutput       `json:"outputs,omitempty"`
}

// ToCap converts a registry response to a standard Cap
func (r *RegistryCapResponse) ToCap() (*Cap, error) {
	// URN must be a string in canonical format
	capUrn, err := urn.NewCapUrnFromString(r.Urn)
	if err != nil {
		return nil, fmt.Errorf("invalid URN string: %w", err)
	}

	// Use title from the response
	title := r.Title
	if title == "" {
		title = "Registry Capability"
	}

	// A dim is named at most once: a definition cannot have been built with
	// two values of one dim.
	if err := media.CheckDimRefs(r.Dims); err != nil {
		return nil, fmt.Errorf("cap '%s' dims: %w", capUrn.String(), err)
	}

	cap := NewCap(capUrn, title, r.Aliases)
	cap.Version = r.Version
	cap.IsAbstract = r.IsAbstract
	cap.CapDescription = r.CapDescription
	cap.Dims = r.Dims
	if r.Metadata != nil {
		cap.Metadata = r.Metadata
	}
	cap.Args = r.Args
	cap.Outputs = r.Outputs

	return cap, nil
}

// Private helper methods

// normalizeCapUrn parses a cap URN and returns its canonical (tag-sorted)
// string form. A parse failure is a HARD error — it is NEVER silently swallowed
// into the raw string, which would let a malformed URN masquerade as a
// cache-miss / "not in manifest" downstream. Callers on a path that returns an
// error propagate this; lookup/void paths log and skip. This never panics.
//
// Mirrors Rust fabric::registry::normalize_cap_urn.
func normalizeCapUrn(urnStr string) (string, error) {
	parsed, err := urn.NewCapUrnFromString(urnStr)
	if err != nil {
		return "", fmt.Errorf("malformed cap URN %q: %w", urnStr, err)
	}
	return parsed.String(), nil
}

// normalizeMediaUrn parses a media URN and returns its canonical (tag-sorted)
// string form. A parse failure is a HARD error — never silently swallowed into
// the raw string. This never panics.
//
// Mirrors Rust fabric::registry::normalize_media_urn.
func normalizeMediaUrn(urnStr string) (string, error) {
	parsed, err := urn.NewMediaUrnFromString(urnStr)
	if err != nil {
		return "", fmt.Errorf("malformed media URN %q: %w", urnStr, err)
	}
	return parsed.String(), nil
}

// Validation functions

// IdentityCap constructs the canonical identity Cap definition.
//
// The identity cap accepts any media type as input and echoes it as output
// unchanged. It is mandatory in every capability set so the resolver's
// source-to-cap-arg matching can route through identity in any notation.
//
// The reference declares this in `standard::caps`; Go's `standard` package sits
// BELOW `cap` in the import graph and so cannot name the `Cap` type. Declaring
// it here is the same object at a different site — an object-level divergence,
// not a behavioral one.
func IdentityCap() (*Cap, error) {
	identityUrn := standard.CapIdentity
	u, err := urn.NewCapUrnFromString(identityUrn)
	if err != nil {
		// CAP_IDENTITY is a build-time constant and must always parse. A bad
		// one is a serious defect, but it must NOT crash registry construction
		// — return the error so the caller can log and skip identity seeding.
		return nil, fmt.Errorf("IdentityCap: failed to parse identity URN %q: %w", identityUrn, err)
	}
	desc := "The categorical identity morphism. Echoes input as output unchanged. Mandatory in every capability set."
	c := &Cap{
		Urn:            u,
		Title:          "Identity",
		Aliases:        []string{"identity"},
		CapDescription: &desc,
		Metadata:       make(map[string]string),
		Args: []CapArg{
			NewCapArg("media:", "input", true, []ArgSource{{Stdin: strPtr("media:")}}),
		},
	}
	c.AddOutput(*NewCapOutput("media:", "output", "The input data, unchanged"))
	return c, nil
}

// DiscardCap constructs the canonical discard Cap definition: the terminal
// morphism, which accepts any input and declares no output (`out=media:void`,
// RULE21). Declared here for the reason IdentityCap is.
func DiscardCap() (*Cap, error) {
	u, err := urn.NewCapUrnFromString(standard.CapDiscard)
	if err != nil {
		return nil, fmt.Errorf("DiscardCap: failed to parse discard URN %q: %w", standard.CapDiscard, err)
	}
	desc := "The terminal morphism. Accepts any input and produces void output. Standard but not mandatory."
	return &Cap{
		Urn:            u,
		Title:          "Discard",
		Aliases:        []string{"discard"},
		CapDescription: &desc,
		Metadata:       make(map[string]string),
		Args: []CapArg{
			NewCapArg("media:", "input", true, []ArgSource{{Stdin: strPtr("media:")}}),
		},
	}, nil
}

// AdapterSelectionCap constructs the canonical adapter-selection Cap
// definition. It takes any file content (`media:`) and answers a JSON record
// whose `media_urns` lists the media URNs the cartridge claims the file is,
// at least one. The output is optional: a cartridge with nothing to claim
// gives no answer, and the request ends with an empty END. The runtime serves
// the cap with this definition whether or not a cartridge's manifest declares
// it. Declared here for the reason IdentityCap is.
func AdapterSelectionCap() (*Cap, error) {
	u, err := urn.NewCapUrnFromString(standard.CapAdapterSelection)
	if err != nil {
		return nil, fmt.Errorf("AdapterSelectionCap: failed to parse adapter-selection URN %q: %w", standard.CapAdapterSelection, err)
	}
	desc := "Content inspection adapter. Inspects file content and answers the media URNs it claims the file is; with no claim it gives no answer, and its output does not fire."
	c := &Cap{
		Urn:            u,
		Title:          "Adapter Selection",
		Aliases:        []string{"adapter-selection"},
		CapDescription: &desc,
		Metadata:       make(map[string]string),
		Args: []CapArg{
			NewCapArg("media:", "input", true, []ArgSource{{Stdin: strPtr("media:")}}),
		},
	}
	output := NewCapOutput(
		standard.MediaAdapterSelection, "output",
		"JSON object whose media_urns array names the kinds the file is claimed as, at least one; absent when the cartridge claims nothing",
	)
	output.Optional = true
	c.AddOutput(*output)
	return c, nil
}

// strPtr returns a pointer to the given string (helper for ArgSource.Stdin).
func strPtr(s string) *string { return &s }

// =============================================================================
// Alias resolution (cap registry surface)
// =============================================================================
