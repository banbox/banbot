package runner

import (
	"fmt"
	"math"
	"slices"

	"github.com/banbox/banbot/internal/defs"
	"github.com/banbox/banbot/pkg/stats"
)

// Params reads the numeric `params:` of one run_policy item with defaults,
// mirroring the time-series `pol.Param(name, def)`. It works on a private copy,
// so reading never alters the Config or its manifest identity.
//
// Errors (for example a non-integer value for Int) accumulate; check Err once
// after reading everything. Unused lists parameters nobody asked for, which
// catches typos such as `windw: 30` that would otherwise fall back silently.
type Params struct {
	Values map[string]float64
	used   map[string]bool
	errs   []error
	schema map[string]defs.Param // declared by reads: name -> type and default
	order  []string
}

// Params returns an accessor over this Config's parameters.
func (c Config) Params() *Params {
	p := &Params{Values: make(map[string]float64, len(c.Manifest.Parameters)), used: map[string]bool{}, schema: map[string]defs.Param{}}
	for k, v := range c.Manifest.Parameters {
		p.Values[k] = v
	}
	return p
}

// Float returns the parameter or def when it is absent.
func (p *Params) Float(name string, def float64) float64 {
	return p.read(name, defs.Number, def)
}

// declare records the type and default of a parameter the first time it is read.
func (p *Params) declare(name, typ string, def float64) {
	if _, ok := p.schema[name]; ok {
		return
	}
	if p.schema == nil {
		p.schema = map[string]defs.Param{}
	}
	var dv any = def
	switch typ {
	case defs.Integer:
		dv = int(def)
	case defs.Boolean:
		dv = def != 0
	}
	p.schema[name] = defs.Param{Name: name, Type: typ, Path: "params." + name, Default: dv}
	p.order = append(p.order, name)
}

// Declared returns the schema of everything read so far, in read order: the ParamSchema a definition built from
// Params exposes (name, type and default of each read, at path params.<name>).
func (p *Params) Declared() defs.Schema {
	out := make(defs.Schema, len(p.order))
	for i, name := range p.order {
		out[i] = p.schema[name]
	}
	return out
}

// Validate checks the supplied values against a schema (unknown names, bounds, integrality, booleans).
func (p *Params) Validate(schema defs.Schema) error { return schema.Validate(p.Values) }

func (p *Params) read(name, typ string, def float64) float64 {
	p.declare(name, typ, def)
	p.used[name] = true
	v, ok := p.Values[name]
	if !ok {
		return def
	}
	if !stats.IsFinite(v) {
		p.errs = append(p.errs, fmt.Errorf("runner: param %q must be finite", name))
		return def
	}
	return v
}

// Int returns an integer parameter; fractional values are an error, not a truncation.
func (p *Params) Int(name string, def int) int {
	v := p.read(name, defs.Integer, float64(def))
	if v != math.Trunc(v) {
		p.errs = append(p.errs, fmt.Errorf("runner: param %q must be an integer, got %v", name, v))
		return def
	}
	return int(v)
}

// Bool reads 0/1 (YAML true/false are decoded as numbers by the loader only
// when written as 0/1); any other value is an error.
func (p *Params) Bool(name string, def bool) bool {
	d := 0.0
	if def {
		d = 1
	}
	switch v := p.read(name, defs.Boolean, d); v {
	case 0:
		return false
	case 1:
		return true
	default:
		p.errs = append(p.errs, fmt.Errorf("runner: param %q must be 0 or 1, got %v", name, v))
		return def
	}
}

// Err returns the first accumulated error, if any.
func (p *Params) Err() error {
	if len(p.errs) == 0 {
		return nil
	}
	return p.errs[0]
}

// Unused returns supplied parameter names that were never read, sorted.
// `window` and `k` are consumed by the loader itself and are not reported.
func (p *Params) Unused() []string {
	var out []string
	for name := range p.Values {
		if !p.used[name] && name != "window" && name != "k" {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}
