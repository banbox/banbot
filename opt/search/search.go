// Package search holds the parameter search of hyper optimization: the Sampler contract (ask/tell, batch ask), the
// registry of named samplers and the registry of named pickers that choose the best trial of a set.
//
// A Sampler is driven by one goroutine: Ask a batch, evaluate the batch (in parallel if wanted), Tell the results in
// the order they were asked. Because results are told in a fixed order, a run is deterministic for a given seed and
// batch size regardless of how the evaluations are scheduled.
package search

import (
	"fmt"
	"reflect"
	"slices"

	"github.com/banbox/banbot/internal/defs"
	"github.com/banbox/banbot/internal/registry"
)

// Trial is one parameter set to evaluate.
type Trial struct {
	// Number is the position of the trial in the run, starting at 0.
	Number int
	// Params are the regularized values (integer parameters rounded, normal-distribution edges applied) to run.
	Params map[string]float64
}

// Result is the outcome of one asked trial.
type Result struct {
	Number int
	// Loss is the value to minimize.
	Loss float64
	// Failed marks a trial that produced no loss; the sampler learns nothing from it.
	Failed bool
}

// Sampler proposes parameter sets and learns from their results.
type Sampler interface {
	// Ask returns up to n trials to evaluate next. It returns fewer than n (at least one) when the sampler needs
	// results before it can propose more, and nil once the run is complete.
	Ask(n int) []Trial
	// Tell reports the results of previously asked trials, in the order they were asked.
	Tell(results []Result)
}

// Spec is the search request handed to a sampler factory.
type Spec struct {
	// Schema is the declared search space: every parameter must be a bounded number.
	Schema defs.Schema
	// Rounds is the number of trials of the run.
	Rounds int
	// Seed seeds the sampler's random source; the same seed and batch size reproduce the same trials.
	Seed int64
	// Points are the explicit parameter sets of the grid sampler.
	Points []map[string]float64
}

// Factory builds a sampler.
type Factory func(Spec) (Sampler, error)

var samplers = registry.New[string, Factory]("opt.search.sampler")

// RegisterSampler adds a named sampler.
func RegisterSampler(name string, factory Factory) { samplers.MustRegister(name, factory) }

// SamplerNames lists the registered sampler names, sorted.
func SamplerNames() []string { return registry.Names(samplers) }

// New builds the named sampler; an unknown name is an error that lists the registered names.
func New(name string, spec Spec) (Sampler, error) {
	factory, ok := samplers.Lookup(name)
	if !ok {
		return nil, fmt.Errorf("invalid sampler: %s (known: %v)", name, SamplerNames())
	}
	return factory(spec)
}

// Picker chooses the best item of a set; it returns nil when it cannot decide (the caller falls back).
type Picker[T any] func(items []T) T

// Pickers is a registry of named pickers with a default and a last-resort score pick.
type Pickers[T any] struct {
	reg      *registry.Registry[string, Picker[T]]
	Default  string
	Fallback Picker[T]
}

// NewPickers creates an empty picker registry.
func NewPickers[T any](name, def string, fallback Picker[T]) *Pickers[T] {
	return &Pickers[T]{reg: registry.New[string, Picker[T]](name), Default: def, Fallback: fallback}
}

// Register adds a named picker.
func (p *Pickers[T]) Register(name string, picker Picker[T]) { p.reg.MustRegister(name, picker) }

// Lookup returns the named picker.
func (p *Pickers[T]) Lookup(name string) (Picker[T], bool) { return p.reg.Lookup(name) }

// Names lists the registered picker names, sorted.
func (p *Pickers[T]) Names() []string { return registry.Names(p.reg) }

// Best applies the named picker (the default for an unknown or empty name) to the items; ok is false for an empty
// set. known reports whether the name was registered.
func (p *Pickers[T]) Best(items []T, name string) (best T, known bool) {
	var zero T
	if len(items) == 0 {
		return zero, false
	}
	pick, known := p.reg.Lookup(name)
	def := p.reg.Get(p.Default)
	if def == nil {
		panic(fmt.Sprintf("picker registry %q has no default %q", p.Default, p.Default))
	}
	if pick == nil {
		pick = def
	}
	best = pick(slices.Clone(items))
	if isNil(best) {
		best = def(slices.Clone(items))
		if isNil(best) && p.Fallback != nil {
			best = p.Fallback(slices.Clone(items))
		}
	}
	return best, known
}

func isNil[T any](v T) bool {
	rv := reflect.ValueOf(&v).Elem()
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func:
		return rv.IsNil()
	}
	return false
}
