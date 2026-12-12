package runner

import (
	"sync"

	"github.com/banbox/banbot/factor"
	"github.com/banbox/banbot/factor/research"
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
			"momentum-vol": func(c Config) (*factor.Plan, research.ComboSpec, error) { return research.MomentumVolPlan(c.Factor) },
		},
		Policies: map[string]PortfolioPolicyFactory{"lifecycle-v1": factor.NewLifecyclePolicy},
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
	builders   *registry.Registry[string, DefinitionBuilder]
	portfolios *registry.Registry[string, PortfolioBuilder]
	factories  *registry.Registry[string, portfolioFactoryRegistration]
	metadata   *registry.Registry[string, DefinitionMetadata]
	policies   *registry.Registry[string, PortfolioPolicyFactory]
	pairLegs   *registry.Registry[string, func(*Params) (PairsSpec, error)]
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
		builders:   registry.New[string, DefinitionBuilder]("runner.definition"),
		portfolios: registry.New[string, PortfolioBuilder]("runner.portfolio"),
		factories:  registry.New[string, portfolioFactoryRegistration]("runner.portfolio-factory"),
		metadata:   registry.New[string, DefinitionMetadata]("runner.metadata"),
		policies:   registry.New[string, PortfolioPolicyFactory]("runner.policy"),
		pairLegs:   registry.New[string, func(*Params) (PairsSpec, error)]("runner.pairs"),
		identity:   map[string]string{},
		bound:      map[string]string{},
		scripts:    map[string]scriptRegistration{},
		Models:     research.NewModels(),
	}
	if b.Models != nil {
		rg.Models = b.Models()
	}
	for name, builder := range b.Definitions {
		rg.builders.MustRegister(name, builder)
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
