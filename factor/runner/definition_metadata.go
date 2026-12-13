package runner

import (
	"fmt"
	"slices"
	"strings"

	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/internal/defs"
)

// DefinitionParameter describes an existing YAML field relative to run_policy; it is the shared parameter
// declaration of internal/defs. Boolean parameters under params are written as the CLI's numeric 0/1.
type DefinitionParameter = defs.Param

// DefinitionInput describes a default input. An empty TimeFrame uses the decision timeframe.
type DefinitionInput struct {
	Source    string   `json:"source"`
	TimeFrame string   `json:"timeframe,omitempty"`
	Fields    []string `json:"fields"`
}

type DefinitionMetadata struct {
	ID               string            `json:"id"`
	Name             string            `json:"name"`
	Version          string            `json:"version,omitempty"`
	Parameters       defs.Schema       `json:"parameters,omitempty"`
	DataRequirements []DefinitionInput `json:"data_requirements,omitempty"`
}

func momentumVolMetadata() DefinitionMetadata {
	cfg := research.DefaultMomentumVolConfig()
	windowMin, kMin := 2.0, 1.0
	return DefinitionMetadata{
		ID: "factor:momentum-vol", Name: "momentum-vol", Version: "1",
		Parameters: []DefinitionParameter{
			{Name: "window", Type: "integer", Path: "params.window", Default: cfg.Window, Minimum: &windowMin, Description: "Lookback in decision bars for momentum and volatility."},
			{Name: "k", Type: "integer", Path: "portfolio.k", FallbackPath: "params.k", Default: 10, Minimum: &kMin, Description: "Number of positions per side for the default portfolio."},
			{Name: "panel", Type: "string", Path: "research.panel", Default: "all", Choices: []string{"all", "none"}, Description: "Factor panel retention for research output."},
			{Name: "source_event_decisions", Type: "boolean", Path: "decision.source_event_decisions", Default: false, Description: "Use source events as decision times in historical runs. Requires a source and timeframe and zero decision delay."},
			{Name: "source", Type: "string", Path: "decision.source", Description: "Input source for source-event decisions."},
			{Name: "timeframe", Type: "string", Path: "decision.timeframe", Description: "Input timeframe for source-event decisions."},
		},
		DataRequirements: []DefinitionInput{{Source: cfg.Source, Fields: []string{cfg.Field}}},
	}
}

// RegisterDefinitionMetadata attaches an owned, read-only declaration to an
// already registered definition. The builder continues to own validation.
// Parameter defaults are scalar values accepted by the corresponding YAML fields.
func (rg *Registry) RegisterDefinitionMetadata(name string, metadata DefinitionMetadata) error {
	if err := checkDefinitionSchema(name, metadata.Version, metadata.Parameters); err != nil {
		return err
	}
	if name == "momentum-vol" {
		return fmt.Errorf("runner: definition %q must be registered without existing metadata", name)
	}
	if err := rg.definitions.Describe(name, metadata.Version, metadata.Parameters); err != nil {
		return fmt.Errorf("runner: definition %q must be registered without existing metadata", name)
	}
	if len(metadata.DataRequirements) > 0 {
		inputs := cloneDefinitionMetadata(metadata).DataRequirements
		if err := rg.inputs.Register(name, inputs); err != nil {
			return fmt.Errorf("runner: definition %q must be registered without existing metadata", name)
		}
	}
	return nil
}

// checkDefinitionSchema validates version and parameter declarations; every parameter maps to a YAML path.
func checkDefinitionSchema(name, version string, schema defs.Schema) error {
	if strings.TrimSpace(version) == "" {
		return fmt.Errorf("runner: definition %q metadata requires a version", name)
	}
	if err := schema.Check(); err != nil {
		return fmt.Errorf("runner: definition %q metadata needs valid parameters: %w", name, err)
	}
	for _, param := range schema {
		if param.Path == "" {
			return fmt.Errorf("runner: definition %q metadata needs unique parameter names and YAML paths", name)
		}
	}
	return nil
}

// DescribeDefinition looks up a registered name, including older registrations
// that have no explicit declaration.
func (rg *Registry) DescribeDefinition(name string) (DefinitionMetadata, bool) {
	if name == "momentum-vol" {
		return momentumVolMetadata(), true
	}
	def, ok := rg.definitions.Lookup(name)
	if !ok {
		return DefinitionMetadata{}, false
	}
	inputs, _ := rg.inputs.Lookup(name)
	return cloneDefinitionMetadata(DefinitionMetadata{ID: "factor:" + name, Name: name, Version: def.Version, Parameters: def.Schema, DataRequirements: inputs}), true
}

// DefinitionSchema returns the declared ParamSchema of a registered definition (nil when undeclared).
func (rg *Registry) DefinitionSchema(name string) (defs.Schema, bool) {
	if name == "momentum-vol" {
		return momentumVolMetadata().Parameters, true
	}
	def, ok := rg.definitions.Lookup(name)
	return def.Schema, ok
}

func cloneDefinitionMetadata(metadata DefinitionMetadata) DefinitionMetadata {
	metadata.Parameters = metadata.Parameters.Clone()
	metadata.DataRequirements = slices.Clone(metadata.DataRequirements)
	for i := range metadata.DataRequirements {
		input := &metadata.DataRequirements[i]
		input.Fields = slices.Clone(input.Fields)
	}
	return metadata
}
