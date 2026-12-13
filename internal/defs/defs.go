// Package defs is the single "definition" concept shared by the factor runner (strategy definitions, portfolio
// builders, stat-arb specs), the research portfolio definitions and the hyper-optimizer search space: a named,
// versioned unit with a ParamSchema and a Build function. The schema drives validation, defaults and scanning, so
// the hyper-optimizer samplers and the runner's parameter scans read the same declaration.
package defs

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/registry"
)

// Parameter value types.
const (
	Integer = "integer"
	Number  = "number"
	Boolean = "boolean"
	String  = "string"
)

// Param declares one parameter. The JSON form is the definition catalog shown to clients.
type Param struct {
	Name         string   `json:"name"`
	Type         string   `json:"type"`
	Path         string   `json:"path"`
	FallbackPath string   `json:"fallback_path,omitempty"`
	Default      any      `json:"default,omitempty"`
	Minimum      *float64 `json:"minimum,omitempty"`
	Maximum      *float64 `json:"maximum,omitempty"`
	Description  string   `json:"description"`
	Choices      []string `json:"choices,omitempty"`
	// Normal makes samplers draw the value from a bell-shaped distribution around Mean (Rate: the larger, the
	// tighter) instead of uniformly over [Minimum, Maximum]. It only affects search, not validation.
	Normal bool    `json:"normal,omitempty"`
	Mean   float64 `json:"mean,omitempty"`
	Rate   float64 `json:"rate,omitempty"`
}

// Schema is an ordered, uniquely named parameter list.
type Schema []Param

// Lookup finds a parameter by name.
func (s Schema) Lookup(name string) (Param, bool) {
	for _, p := range s {
		if p.Name == name {
			return p, true
		}
	}
	return Param{}, false
}

// Names returns the parameter names in declaration order.
func (s Schema) Names() []string {
	names := make([]string, len(s))
	for i, p := range s {
		names[i] = p.Name
	}
	return names
}

// Check validates the declaration itself: unique non-empty names, known types, scalar defaults, ordered bounds.
func (s Schema) Check() error {
	seen := make(map[string]bool, len(s))
	for _, p := range s {
		if p.Name == "" || seen[p.Name] {
			return fmt.Errorf("defs: parameters need unique non-empty names (%q)", p.Name)
		}
		seen[p.Name] = true
		switch p.Type {
		case Integer, Number, Boolean, String:
		default:
			return fmt.Errorf("defs: parameter %q has invalid type %q", p.Name, p.Type)
		}
		switch p.Default.(type) {
		case nil, bool, string, int, int64, float64:
		default:
			return fmt.Errorf("defs: parameter %q default must be a scalar", p.Name)
		}
		if p.Minimum != nil && p.Maximum != nil && *p.Minimum > *p.Maximum {
			return fmt.Errorf("defs: parameter %q has minimum above maximum", p.Name)
		}
	}
	return nil
}

// Clone deep-copies the schema.
func (s Schema) Clone() Schema {
	out := slices.Clone(s)
	for i := range out {
		p := &out[i]
		p.Choices = slices.Clone(p.Choices)
		if p.Minimum != nil {
			v := *p.Minimum
			p.Minimum = &v
		}
		if p.Maximum != nil {
			v := *p.Maximum
			p.Maximum = &v
		}
	}
	return out
}

// numeric converts a scalar default to float64.
func numeric(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	}
	return 0, false
}

// Defaults returns the numeric defaults (booleans as 0/1); string and undefaulted parameters are omitted.
func (s Schema) Defaults() map[string]float64 {
	out := make(map[string]float64, len(s))
	for _, p := range s {
		if v, ok := numeric(p.Default); ok {
			out[p.Name] = v
		}
	}
	return out
}

// Validate checks numeric values against the schema: unknown names, non-finite numbers, bounds, integrality and
// 0/1 booleans.
func (s Schema) Validate(values map[string]float64) error {
	for name, v := range values {
		p, ok := s.Lookup(name)
		if !ok {
			return fmt.Errorf("defs: unknown parameter %q", name)
		}
		if err := p.CheckValue(v); err != nil {
			return err
		}
	}
	return nil
}

// CheckValue validates one numeric value.
func (p Param) CheckValue(v float64) error {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return fmt.Errorf("defs: parameter %q must be finite", p.Name)
	}
	switch p.Type {
	case Integer:
		if v != math.Trunc(v) {
			return fmt.Errorf("defs: parameter %q must be an integer, got %v", p.Name, v)
		}
	case Boolean:
		if v != 0 && v != 1 {
			return fmt.Errorf("defs: parameter %q must be 0 or 1, got %v", p.Name, v)
		}
	case String:
		return fmt.Errorf("defs: parameter %q is not numeric", p.Name)
	}
	if p.Minimum != nil && v < *p.Minimum || p.Maximum != nil && v > *p.Maximum {
		return fmt.Errorf("defs: parameter %q value %v is outside [%s, %s]", p.Name, v, bound(p.Minimum), bound(p.Maximum))
	}
	return nil
}

func bound(v *float64) string {
	if v == nil {
		return "unbounded"
	}
	return fmt.Sprintf("%g", *v)
}

// Hyper builds the search-space descriptor of a bounded numeric parameter (nil when unbounded or not numeric).
func (p Param) Hyper() *core.Param {
	if p.Minimum == nil || p.Maximum == nil || p.Type != Integer && p.Type != Number {
		return nil
	}
	h := core.PUniform(*p.Minimum, *p.Maximum)
	if p.Normal {
		h = core.PNormF(*p.Minimum, *p.Maximum, p.Mean, p.Rate)
	}
	h.Name, h.IsInt = p.Name, p.Type == Integer
	return h
}

// FromHyper declares a parameter from a strategy hyper-parameter definition.
func FromHyper(h *core.Param) Param {
	lo, hi := h.Min, h.Max
	p := Param{Name: h.Name, Type: Number, Minimum: &lo, Maximum: &hi}
	if h.IsInt {
		p.Type = Integer
	}
	if h.VType == core.VTypeNorm {
		p.Normal, p.Mean, p.Rate = true, h.Mean, h.Rate
	}
	return p
}

// SchemaFromHyper declares a search space from strategy hyper-parameter definitions, keeping their order.
func SchemaFromHyper(params []*core.Param) Schema {
	out := make(Schema, len(params))
	for i, h := range params {
		out[i] = FromHyper(h)
	}
	return out
}

// Axis is one searchable dimension of a schema: the uniform interval a sampler draws from, and the mapping of a
// drawn value to the parameter's regular value.
type Axis struct {
	Name  string
	IsInt bool
	hyper *core.Param
}

// Space is the uniform interval to draw from.
func (a *Axis) Space() (lo, hi float64) { return a.hyper.OptSpace() }

// Regular maps a drawn value to the parameter value; ok is false when it fell outside the bounds and was clamped.
func (a *Axis) Regular(x float64) (float64, bool) { return a.hyper.ToRegular(x) }

// Axes returns the searchable (bounded numeric) parameters in declaration order. Unbounded parameters are not
// searchable and are an error: a sampler cannot invent a range.
func (s Schema) Axes() ([]*Axis, error) {
	axes := make([]*Axis, 0, len(s))
	for _, p := range s {
		h := p.Hyper()
		if h == nil {
			return nil, fmt.Errorf("defs: parameter %q is not a bounded number and cannot be searched", p.Name)
		}
		axes = append(axes, &Axis{Name: p.Name, IsInt: h.IsInt, hyper: h})
	}
	return axes, nil
}

// Narrow returns a copy of the schema where parameter name searches only [lo, hi] uniformly. The new bounds must
// lie inside the declared ones.
func (s Schema) Narrow(name string, lo, hi float64) (Schema, error) {
	out := s.Clone()
	for i := range out {
		if out[i].Name != name {
			continue
		}
		if err := out[i].CheckValue(lo); err != nil {
			return nil, err
		}
		if err := out[i].CheckValue(hi); err != nil {
			return nil, err
		}
		out[i].Minimum, out[i].Maximum, out[i].Normal = &lo, &hi, false
		return out, nil
	}
	return nil, fmt.Errorf("defs: unknown parameter %q", name)
}

// Definition is one named, versioned unit: its parameter declaration and the value that builds it.
type Definition[B any] struct {
	Name    string
	Version string
	Schema  Schema
	Build   B
}

// Check validates the identity and the schema of a definition.
func (d Definition[B]) Check() error {
	if strings.TrimSpace(d.Name) == "" {
		return fmt.Errorf("defs: definition needs a name")
	}
	return d.Schema.Check()
}

// Registry is a name-keyed set of definitions; it is an ordinary registry with definition validation.
type Registry[B any] struct {
	reg *registry.Registry[string, Definition[B]]
}

// NewRegistry creates an empty definition registry.
func NewRegistry[B any](name string) *Registry[B] {
	return &Registry[B]{reg: registry.New[string, Definition[B]](name)}
}

// Register validates and adds a definition; the schema is stored as an owned copy.
func (r *Registry[B]) Register(d Definition[B]) error {
	if err := d.Check(); err != nil {
		return err
	}
	d.Schema = d.Schema.Clone()
	return r.reg.Register(d.Name, d)
}

// Lookup returns a definition with an owned schema copy.
func (r *Registry[B]) Lookup(name string) (Definition[B], bool) {
	d, ok := r.reg.Lookup(name)
	if ok {
		d.Schema = d.Schema.Clone()
	}
	return d, ok
}

// Describe attaches version and schema to an already registered definition that has none yet.
func (r *Registry[B]) Describe(name, version string, schema Schema) error {
	if strings.TrimSpace(version) == "" {
		return fmt.Errorf("defs: definition %q metadata requires a version", name)
	}
	if err := schema.Check(); err != nil {
		return err
	}
	return r.reg.Update(name, func(d Definition[B]) (Definition[B], error) {
		if d.Version != "" || len(d.Schema) > 0 {
			return d, fmt.Errorf("defs: definition %q already described", name)
		}
		d.Version, d.Schema = version, schema.Clone()
		return d, nil
	})
}

// Names returns the sorted definition names.
func (r *Registry[B]) Names() []string { return registry.Names(r.reg) }

// Freeze makes the registry immutable.
func (r *Registry[B]) Freeze() { r.reg.Freeze() }

// ErrUnregisteredDefinition is the error of a run whose factor definition no registry knows (the strategy
// project that registers it is not compiled into this binary).
var ErrUnregisteredDefinition = errors.New("runner: unregistered definition")
