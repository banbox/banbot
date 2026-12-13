package runner

import (
	"errors"
	"slices"
	"strings"

	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/internal/defs"
	"github.com/banbox/banbot/internal/registry"
)

// DefinitionBuilder compiles registered Go definitions; parameters remain in
// Config/Manifest rather than a second expression language.
type DefinitionBuilder func(Config) (*fcore.Plan, research.ComboSpec, error)

// PortfolioBuilder accepts frozen inference and budget evidence, never labels.
type PortfolioBuilder func(fcore.Frame, fcore.Universe, fportfolio.PortfolioSpec, research.PortfolioDefinition) (*fportfolio.TargetPortfolio, []fportfolio.Diagnostic, error)

// PortfolioFactory creates private strategy state for one replay/live run.
// The factory's versioned name and Manifest.Parameters identify its behavior.
// Use a PortfolioPolicy for state that must be committed with execution fills.
type PortfolioFactory func(Config) (PortfolioBuilder, error)

// PortfolioValidator checks parameters without constructing state or resources.
// It receives an owned Config copy.
type PortfolioValidator func(Config) error

type portfolioFactoryRegistration struct {
	create   PortfolioFactory
	validate PortfolioValidator
}

func (rg *Registry) RegisterPortfolioBuilder(name string, builder PortfolioBuilder) error {
	if name == "" || name == "top-bottom-k-v1" || builder == nil {
		return errors.New("runner: custom portfolio builder needs unique versioned name")
	}
	if _, exists := rg.factories.Lookup(name); exists {
		return errors.New("runner: portfolio builder already registered")
	}
	if err := rg.portfolios.Register(name, builder); err != nil {
		return errors.New("runner: portfolio builder already registered")
	}
	return nil
}

// RegisterPortfolioFactory optionally accepts one pure parameter validator.
// Without it, preflight checks identity and registration; constructor errors
// are checked by PreparePortfolioConfig before execution resource assembly.
func (rg *Registry) RegisterPortfolioFactory(name string, factory PortfolioFactory, validators ...PortfolioValidator) error {
	if len(validators) > 1 || len(validators) == 1 && validators[0] == nil {
		return errors.New("runner: portfolio factory accepts at most one non-nil validator")
	}
	if name == "" || !strings.Contains(name, "-v") || factory == nil || name == "top-bottom-k-v1" {
		return errors.New("runner: portfolio factory needs unique versioned name")
	}
	if _, exists := rg.portfolios.Lookup(name); exists {
		return errors.New("runner: portfolio factory already registered")
	}
	registration := portfolioFactoryRegistration{create: factory}
	if len(validators) == 1 {
		registration.validate = validators[0]
	}
	if err := rg.factories.Register(name, registration); err != nil {
		return errors.New("runner: portfolio factory already registered")
	}
	return nil
}

func (rg *Registry) NewPortfolioBuilder(name string, config Config) (PortfolioBuilder, bool, error) {
	factory, _ := rg.factories.Lookup(name)
	builder := rg.portfolios.Get(name)
	if factory.create != nil {
		owned, err := CloneConfig(config)
		if err != nil {
			return nil, true, err
		}
		builder, err = factory.create(owned)
		if err == nil && builder == nil {
			err = errors.New("runner: portfolio factory returned nil builder")
		}
		return builder, true, err
	}
	return builder, builder != nil, nil
}

func (rg *Registry) ValidatePortfolioBuilder(name string, config Config) (PortfolioBuilder, bool, error) {
	factory, _ := rg.factories.Lookup(name)
	builder := rg.portfolios.Get(name)
	if factory.create == nil {
		return builder, builder != nil, nil
	}
	if factory.validate != nil {
		owned, err := CloneConfig(config)
		if err != nil {
			return nil, true, err
		}
		if err := factory.validate(owned); err != nil {
			return nil, true, err
		}
	}
	return nil, true, nil
}

// PreparePortfolioConfig constructs private portfolio state once for one run.
// Call after preflight and before borrowing accounts or opening execution
// stores, and pass the returned Config through that run only.
func PreparePortfolioConfig(c Config) (Config, error) {
	c, err := ResolveDecisionPortfolio(c)
	if err != nil {
		return c, err
	}
	if c.Observers == nil {
		c.Observers = &RunObservers{} // builder state reports into the Result of the run that uses this Config
	}
	name := c.Manifest.Portfolio.Builder
	if c.PortfolioBuilder == nil && name != "" && name != "top-bottom-k-v1" {
		c.PortfolioBuilder, _, err = c.registry().NewPortfolioBuilder(name, c)
	}
	return c, err
}

// RegisterPortfolioBuilderIdentity binds immutable native builder parameters
// to strategy identity. Existing stateless builders retain their old contract.
func (rg *Registry) RegisterPortfolioBuilderIdentity(name, hash string) error {
	if name == "" || hash == "" {
		return errors.New("runner: builder identity requires name and content hash")
	}
	rg.mu.Lock()
	defer rg.mu.Unlock()
	if _, ok := rg.portfolios.Lookup(name); !ok {
		return errors.New("runner: builder must be registered before its identity")
	}
	if prior := rg.identity[name]; prior != "" && prior != hash {
		return errors.New("runner: builder identity already bound")
	}
	rg.identity[name] = hash
	return nil
}

func (rg *Registry) portfolioBuilderIdentity(name string) string {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	return rg.identity[name]
}

func (rg *Registry) RegisterDefinition(name string, builder DefinitionBuilder) error {
	return rg.RegisterDefinitionSpec(defs.Definition[DefinitionBuilder]{Name: name, Build: builder})
}

// RegisterDefinitionSpec registers a definition together with its version and ParamSchema. Version and Schema
// may be left empty and attached later with RegisterDefinitionMetadata.
func (rg *Registry) RegisterDefinitionSpec(def defs.Definition[DefinitionBuilder]) error {
	if def.Name == "" || def.Build == nil {
		return errors.New("runner: definition needs name and builder")
	}
	if len(def.Schema) > 0 || def.Version != "" {
		if err := checkDefinitionSchema(def.Name, def.Version, def.Schema); err != nil {
			return err
		}
	}
	if err := rg.Definitions.Register(def); err != nil {
		if _, exists := rg.Definitions.Lookup(def.Name); exists {
			return errors.New("runner: definition already registered")
		}
		return err
	}
	return nil
}

// bindDefinitionBuilder makes `definition` use `builder` whenever the run does
// not name a portfolio builder itself, so a strategy that ships its own
// portfolio logic (for example RegisterPairs) needs only one name in YAML.
func (rg *Registry) BindDefinitionBuilder(definition, builder string) {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	rg.bound[definition] = builder
}

func (rg *Registry) BoundDefinitionBuilder(definition string) string {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	return rg.bound[definition]
}

func (rg *Registry) definitionBuilder(name string) (DefinitionBuilder, bool) {
	if name == "" {
		name = "momentum-vol"
	}
	def, ok := rg.Definitions.Lookup(name)
	return def.Build, ok
}

// ErrUnregisteredDefinition is the error of a run whose factor definition no registry knows (the strategy
// project that registers it is not compiled into this binary).
var ErrUnregisteredDefinition = errors.New("runner: unregistered definition")

// CompileDefinition exposes the same definition resolution used by both drivers.
func CompileDefinition(c Config) (*fcore.Plan, research.ComboSpec, error) { return compileDecision(c) }

// DefinitionCatalog returns names from this registry's actual registrations.
// Copies keep clients from mutating the registry and sorting stabilizes the UI.
func (rg *Registry) DefinitionCatalog() (builders, portfolios []string) {
	builders = rg.Definitions.Names()
	portfolios = append(portfolios, "top-bottom-k-v1")
	portfolios = append(portfolios, registry.Names(rg.portfolios)...)
	portfolios = append(portfolios, registry.Names(rg.factories)...)
	slices.Sort(portfolios)
	return builders, portfolios
}

// Registration bundles a factor-plan DefinitionBuilder with its per-run
// PortfolioFactory and parameter PortfolioValidator so callers can inspect or
// unit-test a compiled statistical-arbitrage assembly before installing it in
// a Registry.
type Registration struct {
	Name        string
	BuilderName string
	Definition  DefinitionBuilder
	Factory     PortfolioFactory
	Validator   PortfolioValidator
	// Schema optionally declares the run parameters (params.<name>) of the definition; Install registers the
	// definition at version "1" with it.
	Schema defs.Schema
}

// declaredSchema probes build with default parameters and returns the parameters it reads.
func DeclaredSchema[S any](build func(*Params) (S, error)) defs.Schema {
	p := Config{}.Params()
	_, _ = build(p)
	return p.Declared()
}

// Register installs the definition, portfolio factory, and default builder
// binding in a Registry.
// Install registers reg in rg.
func (rg *Registry) Install(r Registration) error {
	if r.Name == "" || r.BuilderName == "" || r.Definition == nil || r.Factory == nil {
		return errors.New("runner: incomplete strategy registration")
	}
	def := defs.Definition[DefinitionBuilder]{Name: r.Name, Build: r.Definition}
	if len(r.Schema) > 0 {
		def.Version, def.Schema = "1", r.Schema
	}
	if err := rg.RegisterDefinitionSpec(def); err != nil {
		return err
	}
	var err error
	if r.Validator != nil {
		err = rg.RegisterPortfolioFactory(r.BuilderName, r.Factory, r.Validator)
	} else {
		err = rg.RegisterPortfolioFactory(r.BuilderName, r.Factory)
	}
	if err != nil {
		return err
	}
	rg.BindDefinitionBuilder(r.Name, r.BuilderName)
	return nil
}
