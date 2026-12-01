package cap

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/machinefabric/capdag-go/media"
	"github.com/xeipuuv/gojsonschema"
)

// SchemaValidationError represents errors that occur during JSON schema validation
type SchemaValidationError struct {
	Type     string      `json:"type"`
	CapUrn   string      `json:"cap_urn,omitempty"`
	Argument string      `json:"argument,omitempty"`
	Details  string      `json:"details"`
	Value    interface{} `json:"value,omitempty"`
}

func (e *SchemaValidationError) Error() string {
	if e.Argument != "" {
		return fmt.Sprintf("Schema validation failed for argument '%s': %s", e.Argument, e.Details)
	}
	return fmt.Sprintf("Schema validation failed: %s", e.Details)
}

// SchemaResolver interface for resolving external schema references
type SchemaResolver interface {
	ResolveSchema(schemaRef string) (interface{}, error)
}

// FileSchemaResolver implements SchemaResolver for file-based schemas
type FileSchemaResolver struct {
	basePath string
}

// NewFileSchemaResolver creates a new file-based schema resolver
func NewFileSchemaResolver(basePath string) *FileSchemaResolver {
	return &FileSchemaResolver{
		basePath: basePath,
	}
}

// ResolveSchema resolves a schema reference to a JSON schema by reading the
// referenced file under basePath and parsing it as JSON. Mirrors the Rust
// reference FileSchemaResolver::resolve_schema: a missing file or invalid JSON
// is a hard MediaUrnNotResolved error (never a fabricated/empty schema).
func (f *FileSchemaResolver) ResolveSchema(schemaRef string) (interface{}, error) {
	schemaPath := filepath.Join(f.basePath, schemaRef)

	content, err := os.ReadFile(schemaPath)
	if err != nil {
		return nil, &SchemaValidationError{
			Type:    "UnresolvableMediaUrn",
			Details: fmt.Sprintf("Media URN '%s' could not be resolved: File not found", schemaRef),
		}
	}

	var schema interface{}
	if err := json.Unmarshal(content, &schema); err != nil {
		return nil, &SchemaValidationError{
			Type:    "UnresolvableMediaUrn",
			Details: fmt.Sprintf("Media URN '%s' could not be resolved: Invalid JSON", schemaRef),
		}
	}
	return schema, nil
}

// SchemaValidator provides JSON Schema Draft-7 validation capabilities
type SchemaValidator struct {
	resolver SchemaResolver
}

// NewSchemaValidator creates a new schema validator
func NewSchemaValidator() *SchemaValidator {
	return &SchemaValidator{}
}

// NewSchemaValidatorWithResolver creates a new schema validator with a schema resolver
func NewSchemaValidatorWithResolver(resolver SchemaResolver) *SchemaValidator {
	return &SchemaValidator{
		resolver: resolver,
	}
}

// ValidateArgumentWithSchema validates an argument value against a provided schema
// The schema comes from the resolved media def
func (sv *SchemaValidator) ValidateArgumentWithSchema(arg *CapArg, schema interface{}, value interface{}) error {
	if schema == nil {
		return nil // No schema to validate against
	}
	return sv.validateValueAgainstSchema(arg.MediaUrn, value, schema, "argument")
}

// ValidateOutputWithSchema validates output value against a provided schema
// The schema comes from the resolved media def
func (sv *SchemaValidator) ValidateOutputWithSchema(output *CapOutput, schema interface{}, value interface{}) error {
	if schema == nil {
		return nil // No schema to validate against
	}
	return sv.validateValueAgainstSchema("output", value, schema, "output")
}

// ValidateArgument validates a single argument against the schemas its media
// URN resolves to: the definition of each shape of its base. The value passes
// when one of them takes it; a definition declaring no schema takes every
// value.
func (sv *SchemaValidator) ValidateArgument(arg *CapArg, value interface{}, registry media.MediaDefSource) error {
	details, err := sv.shapeRefusals(arg.MediaUrn, value, registry)
	if err != nil || details == "" {
		return err
	}
	return &SchemaValidationError{
		Type:     "MediaValidation",
		Argument: arg.MediaUrn,
		Details:  details,
		Value:    value,
	}
}

// ValidateOutput validates output against the schemas its media URN resolves
// to, as an argument is validated.
func (sv *SchemaValidator) ValidateOutput(output *CapOutput, value interface{}, registry media.MediaDefSource) error {
	details, err := sv.shapeRefusals(output.MediaUrn, value, registry)
	if err != nil || details == "" {
		return err
	}
	return &SchemaValidationError{
		Type:    "OutputValidation",
		Details: details,
		Value:   value,
	}
}

// shapeRefusals is why no definition mediaUrn resolves to takes value, each
// refusal naming its definition: "" when one takes it.
func (sv *SchemaValidator) shapeRefusals(mediaUrn string, value interface{}, registry media.MediaDefSource) (string, error) {
	definitions, err := media.ResolveMediaUrn(mediaUrn, registry)
	if err != nil {
		return "", &SchemaValidationError{
			Type:     "UnresolvableMediaUrn",
			Argument: mediaUrn,
			Details:  fmt.Sprintf("Media URN '%s' could not be resolved: %v", mediaUrn, err),
		}
	}
	refusals := make([]string, 0, len(definitions))
	for _, definition := range definitions {
		if definition.Schema == nil {
			return "", nil
		}
		details, err := sv.schemaRefusal(value, definition.Schema)
		if err != nil {
			return "", err
		}
		if details == "" {
			return "", nil
		}
		refusals = append(refusals, fmt.Sprintf("media def '%s':\n%s", definition.SpecID, details))
	}
	return strings.Join(refusals, "\n"), nil
}

// ValidateArguments validates all arguments for a capability using media defs
func (sv *SchemaValidator) ValidateArguments(cap *Cap, arguments []interface{}, namedArgs map[string]interface{}, registry media.MediaDefSource) error {
	args := cap.GetArgs()
	if len(args) == 0 {
		return nil
	}

	requiredArgs := cap.GetRequiredArgs()
	optionalArgs := cap.GetOptionalArgs()

	// Validate positional required arguments
	for i, argDef := range requiredArgs {
		var value interface{}
		var found bool

		// Check if this argument has a position
		pos := argDef.GetPosition()
		if pos != nil {
			if *pos < len(arguments) {
				value = arguments[*pos]
				found = true
			}
		} else if i < len(arguments) {
			// Use index-based position
			value = arguments[i]
			found = true
		}

		// Also check named arguments (by media_urn)
		if namedArgs != nil {
			if namedValue, exists := namedArgs[argDef.MediaUrn]; exists {
				value = namedValue
				found = true
			}
		}

		if found {
			if err := sv.ValidateArgument(&argDef, value, registry); err != nil {
				return err
			}
		}
	}

	// Validate optional arguments if provided
	for _, argDef := range optionalArgs {
		var value interface{}
		var found bool

		// Check named arguments first for optional args (by media_urn)
		if namedArgs != nil {
			if namedValue, exists := namedArgs[argDef.MediaUrn]; exists {
				value = namedValue
				found = true
			}
		}

		// Check positional if not found in named args
		pos := argDef.GetPosition()
		if !found && pos != nil {
			if *pos < len(arguments) {
				value = arguments[*pos]
				found = true
			}
		}

		if found {
			if err := sv.ValidateArgument(&argDef, value, registry); err != nil {
				return err
			}
		}
	}

	return nil
}

// validateValueAgainstSchema holds value to one schema, the error naming
// name (an argument's media URN) or the output.
func (sv *SchemaValidator) validateValueAgainstSchema(name string, value interface{}, schema interface{}, context string) error {
	details, err := sv.schemaRefusal(value, schema)
	if err != nil || details == "" {
		return err
	}
	if context == "argument" {
		return &SchemaValidationError{
			Type:     "MediaValidation",
			Argument: name,
			Details:  details,
			Value:    value,
		}
	}
	return &SchemaValidationError{
		Type:    "OutputValidation",
		Details: details,
		Value:   value,
	}
}

// schemaRefusal is why schema refuses value, one line for each of its errors:
// "" when it takes it.
func (sv *SchemaValidator) schemaRefusal(value interface{}, schema interface{}) (string, error) {
	schemaBytes, err := json.Marshal(schema)
	if err != nil {
		return "", &SchemaValidationError{
			Type:    "SchemaCompilation",
			Details: fmt.Sprintf("Failed to marshal schema: %v", err),
		}
	}
	valueBytes, err := json.Marshal(value)
	if err != nil {
		return "", &SchemaValidationError{
			Type:    "InvalidJson",
			Details: fmt.Sprintf("Failed to marshal value for validation: %v", err),
			Value:   value,
		}
	}
	result, err := gojsonschema.Validate(gojsonschema.NewBytesLoader(schemaBytes), gojsonschema.NewBytesLoader(valueBytes))
	if err != nil {
		return "", &SchemaValidationError{
			Type:    "SchemaCompilation",
			Details: fmt.Sprintf("Failed to validate schema: %v", err),
		}
	}
	if result.Valid() {
		return "", nil
	}
	lines := make([]string, 0, len(result.Errors()))
	for _, desc := range result.Errors() {
		lines = append(lines, fmt.Sprintf("  - %s", desc))
	}
	return strings.Join(lines, "\n"), nil
}
