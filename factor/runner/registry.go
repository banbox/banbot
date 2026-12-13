package runner

import (
	"sync"

	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/internal/defs"
	"github.com/banbox/banbot/internal/registry"
)

// Builtins is the set of registrations every Registry starts with.
type Builtins struct {
	Definitions map[string]DefinitionBuilder
	Policies    map[string]PortfolioPolicyFactory
	Models      func() *research.Models
}

// DefaultBuiltins returns the engine's built-in definition (momentum-vol), the
// lifecycle-v1 portfolio policy and the built-in research models.
func DefaultBuiltins() Builtins {
	return Builtins{
		Definitions: map[string]DefinitionBuilder{
			"momentum-vol": func(c Config) (*fcore.Plan, research.ComboSpec, error) { return research.MomentumVolPlan(c.Factor) },
		},
		Policies: map[string]PortfolioPolicyFactory{"lifecycle-v1": fportfolio.NewLifecyclePolicy},
		Models:   research.DefaultModels,
	}
}

// Registry owns every registration a run resolves by name: definitions,
// portfolio builders/factories, bound defaults, builder identities, definition
// metadata, portfolio policies, pairs leg resolvers, script hook names and research
// models. Independent registries never share state, so several engines (or
// tests) can coexist in one process. A Config selects its registry through
// Config.Registry; nil falls back to Default().
type Registry struct {
	Definitions *defs.Registry[DefinitionBuilder]
	inputs      *registry.Registry[string, []DefinitionInput] // declared default data requirements by definition
	portfolios  *registry.Registry[string, PortfolioBuilder]
	factories   *registry.Registry[string, portfolioFactoryRegistration]
	policies    *registry.Registry[string, PortfolioPolicyFactory]
	pairLegs    *registry.Registry[string, func(Config) [][2]int32] // pairs strategy builder -> leg SIDs of a run
	// Models holds the research model factories used by model portfolio builders.
	Models *research.Models

	mu       sync.Mutex
	identity map[string]string // portfolio builder -> immutable parameter hash
	bound    map[string]string // definition -> default portfolio builder
	scripts  map[string]scriptRegistration
}

// NewRegistry returns a registry seeded with b.
func NewRegistry(b Builtins) *Registry {
	rg := &Registry{
		Definitions: defs.NewRegistry[DefinitionBuilder]("runner.definition"),
		inputs:      registry.New[string, []DefinitionInput]("runner.definition-inputs"),
		portfolios:  registry.New[string, PortfolioBuilder]("runner.portfolio"),
		factories:   registry.New[string, portfolioFactoryRegistration]("runner.portfolio-factory"),
		policies:    registry.New[string, PortfolioPolicyFactory]("runner.policy"),
		pairLegs:    registry.New[string, func(Config) [][2]int32]("runner.pairs"),
		identity:    map[string]string{},
		bound:       map[string]string{},
		scripts:     map[string]scriptRegistration{},
		Models:      research.NewModels(),
	}
	if b.Models != nil {
		rg.Models = b.Models()
	}
	for name, builder := range b.Definitions {
		if err := rg.Definitions.Register(defs.Definition[DefinitionBuilder]{Name: name, Build: builder}); err != nil {
			panic(err)
		}
	}
	for name, factory := range b.Policies {
		rg.policies.MustRegister(name, factory)
	}
	return rg
}

// NewDefaultRegistry is NewRegistry(DefaultBuiltins()).
func NewDefaultRegistry() *Registry { return NewRegistry(DefaultBuiltins()) }

var defaultRegistry = NewDefaultRegistry()

// Default is the process-level registry used by CLI entry points and by Configs
// that carry no explicit Registry.
func Default() *Registry { return defaultRegistry }

func (c Config) registry() *Registry {
	if c.Registry != nil {
		return c.Registry
	}
	return defaultRegistry
}

// RegisterPairLegs records how to resolve the (Y, X) leg SIDs of the pairs strategy bound to builderName; the
// engine uses them to reduce the point-in-time universe by pair.
func (rg *Registry) RegisterPairLegs(builderName string, resolve func(Config) [][2]int32) error {
	return rg.pairLegs.Register(builderName, resolve)
}

// registeredPairLegs returns the (Y, X) SIDs of the run's pairs strategy, nil when the run is not a pairs one.
func registeredPairLegs(c Config) [][2]int32 {
	name := c.Manifest.Portfolio.Builder
	if name == "" {
		name = c.registry().BoundDefinitionBuilder(c.Definition)
	}
	resolve, ok := c.registry().pairLegs.Lookup(name)
	if !ok || resolve == nil {
		return nil
	}
	return resolve(c)
}
