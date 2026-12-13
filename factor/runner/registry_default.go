package runner

import (
	fportfolio "github.com/banbox/banbot/factor/portfolio"
)

// Package-level registration helpers act on Default(), the process registry of
// CLI entry points. Embedders and tests that need isolation create their own
// Registry and set Config.Registry.

func RegisterPortfolioBuilder(name string, builder PortfolioBuilder) error {
	return defaultRegistry.RegisterPortfolioBuilder(name, builder)
}
func RegisterPortfolioFactory(name string, factory PortfolioFactory, validators ...PortfolioValidator) error {
	return defaultRegistry.RegisterPortfolioFactory(name, factory, validators...)
}
func RegisterPortfolioBuilderIdentity(name, hash string) error {
	return defaultRegistry.RegisterPortfolioBuilderIdentity(name, hash)
}
func RegisterDefinition(name string, builder DefinitionBuilder) error {
	return defaultRegistry.RegisterDefinition(name, builder)
}
func RegisterDefinitionMetadata(name string, metadata DefinitionMetadata) error {
	return defaultRegistry.RegisterDefinitionMetadata(name, metadata)
}
func RegisterPortfolioPolicy(name string, factory PortfolioPolicyFactory) error {
	return defaultRegistry.RegisterPortfolioPolicy(name, factory)
}
func RegisterFactor(name string, build func(FactorContext) (FactorSpec, error)) error {
	return defaultRegistry.RegisterFactor(name, build)
}
func RegisterModelPortfolioBuilder(name string, config ModelBuilderConfig) error {
	return defaultRegistry.RegisterModelPortfolioBuilder(name, config)
}
func RegisterRiskPortfolioBuilder(name string, config RiskBuilderConfig) error {
	return defaultRegistry.RegisterRiskPortfolioBuilder(name, config)
}
func RegisterScriptPortfolio(ref ScriptRef, opts ScriptHookOptions) (string, *ScriptHookAudit, error) {
	return defaultRegistry.RegisterScriptPortfolio(ref, opts)
}

// Register installs the registration in Default().
func (r Registration) Register() error { return defaultRegistry.Install(r) }

func DefinitionCatalog() (builders, portfolios []string) { return defaultRegistry.DefinitionCatalog() }
func DescribeDefinition(name string) (DefinitionMetadata, bool) {
	return defaultRegistry.DescribeDefinition(name)
}
func NewPortfolioPolicy(c fportfolio.PortfolioPolicyConfig) (fportfolio.PortfolioPolicy, error) {
	return defaultRegistry.NewPortfolioPolicy(c)
}
func PortfolioPolicyCatalog() []string { return defaultRegistry.PortfolioPolicyCatalog() }
