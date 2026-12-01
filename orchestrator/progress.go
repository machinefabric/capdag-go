package orchestrator

import (
	"fmt"
	"strconv"
)

// Progress mapping — ported from Rust's orchestrator/executor.rs.
//
// This is the single progress-mapping computation used everywhere progress is
// subdivided: DAG per-group subdivision, ForEach per-item subdivision, peer-call
// range delegation, and cartridge frame-to-callback mapping. No ad-hoc
// derivations elsewhere.

// CapProgressFn is a callback for reporting per-cap progress.
// Parameters: (progress 0.0–1.0, cap URN string, human-readable message).
// Mirrors Rust's CapProgressFn type alias.
type CapProgressFn func(progress float32, capUrn string, msg string)

// clampUnit clamps a value to [0.0, 1.0]. Mirrors Rust's f32::clamp(0.0, 1.0).
func clampUnit(v float32) float32 {
	if v < 0.0 {
		return 0.0
	}
	if v > 1.0 {
		return 1.0
	}
	return v
}

// MapProgress maps child progress [0.0, 1.0] into a parent range
// [base, base + weight].
//
// This is the canonical progress mapping formula. The child value is clamped to
// [0.0, 1.0] before mapping, so the result is always within [base, base+weight].
// Mirrors Rust's map_progress.
func MapProgress(childProgress, base, weight float32) float32 {
	return base + clampUnit(childProgress)*weight
}

// ProgressMapper wraps a CapProgressFn with a progress range subdivision.
// Mirrors Rust's ProgressMapper.
type ProgressMapper struct {
	base   float32
	weight float32
	parent CapProgressFn
}

// NewProgressMapper creates a mapper that maps child [0.0, 1.0] into parent
// [base, base + weight]. Mirrors Rust's ProgressMapper::new.
func NewProgressMapper(parent CapProgressFn, base, weight float32) *ProgressMapper {
	return &ProgressMapper{base: base, weight: weight, parent: parent}
}

// Report reports child progress. The value is clamped to [0.0, 1.0] and mapped
// into the parent range before being forwarded to the parent callback.
// Mirrors Rust's ProgressMapper::report.
func (m *ProgressMapper) Report(childProgress float32, capUrn string, msg string) {
	overall := MapProgress(childProgress, m.base, m.weight)
	m.parent(overall, capUrn, msg)
}

// AsCapProgressFn returns a CapProgressFn that forwards through this mapper.
// Mirrors Rust's ProgressMapper::as_cap_progress_fn.
func (m *ProgressMapper) AsCapProgressFn() CapProgressFn {
	return func(p float32, capUrn string, msg string) {
		m.Report(p, capUrn, msg)
	}
}

// SubMapper creates a sub-mapper over a part of this mapper's range: the part
// from subBase of it, subWeight long, each a fraction of this range.
//
// subBase is clamped to [0, 1], and subWeight to [0, 1] and then to what
// remains after subBase, so the part always lies within this mapper's range
// and never reports into a sibling's share. For example, of a mapper over
// [0.2, 0.8] (base=0.2, weight=0.6), SubMapper(0.5, 0.5) maps to [0.5, 0.8]
// and SubMapper(0.8, 0.5) to [0.68, 0.8]. A NaN subBase or subWeight is
// refused with a *ProgressRangeError naming it. Mirrors Rust's
// ProgressMapper::sub_mapper.
func (m *ProgressMapper) SubMapper(subBase, subWeight float32) (*ProgressMapper, error) {
	for _, argument := range []struct {
		name  string
		value float32
	}{{"sub_base", subBase}, {"sub_weight", subWeight}} {
		if argument.value != argument.value {
			return nil, &ProgressRangeError{Argument: argument.name, Value: argument.value}
		}
	}
	subBase = clampUnit(subBase)
	subWeight = clampUnit(subWeight)
	if remaining := 1 - subBase; subWeight > remaining {
		subWeight = remaining
	}
	return &ProgressMapper{
		base:   MapProgress(subBase, m.base, m.weight),
		weight: subWeight * m.weight,
		parent: m.parent,
	}, nil
}

// ProgressRangeError is a part of a progress range that names no part of it:
// the argument of SubMapper that is not a number. Mirrors Rust's
// ProgressRangeError.
type ProgressRangeError struct {
	Argument string
	Value    float32
}

func (e *ProgressRangeError) Error() string {
	return fmt.Sprintf("a progress sub-range's %s is %s, which is not a number",
		e.Argument, strconv.FormatFloat(float64(e.Value), 'g', -1, 32))
}
