package runner

import (
	"errors"
	"strings"

	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/internal/registry"
)

type PortfolioPolicyFactory = fportfolio.PortfolioPolicyFactory

func (rg *Registry) RegisterPortfolioPolicy(name string, factory PortfolioPolicyFactory) error {
	if name == "" || !strings.Contains(name, "-v") || factory == nil {
		return errors.New("runner: custom portfolio policy requires versioned name and factory")
	}
	if err := rg.policies.Register(name, factory); err != nil {
		return errors.New("runner: portfolio policy already registered")
	}
	return nil
}

// NewPortfolioPolicy creates a private instance for one run/strategy.
func (rg *Registry) NewPortfolioPolicy(c fportfolio.PortfolioPolicyConfig) (fportfolio.PortfolioPolicy, error) {
	f, ok := rg.policies.Lookup(c.Policy)
	if !ok {
		return nil, errors.New("runner: unknown portfolio policy")
	}
	return f(fportfolio.ClonePortfolioPolicyConfig(c))
}

func (rg *Registry) PortfolioPolicyCatalog() []string { return registry.Names(rg.policies) }
