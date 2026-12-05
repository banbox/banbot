package runner

import (
	"fmt"
	"slices"
	"strings"

	"github.com/banbox/banbot/factor/research"
)

// DefinitionParameter describes an existing YAML field relative to run_policy.
// Boolean parameters under params are written as the CLI's numeric 0/1.
type DefinitionParameter struct {
	Name         string   `json:"name"`
	Type         string   `json:"type"`
	Path         string   `json:"path"`
	FallbackPath string   `json:"fallback_path,omitempty"`
	Default      any      `json:"default,omitempty"`
	Minimum      *float64 `json:"minimum,omitempty"`
	Maximum      *float64 `json:"maximum,omitempty"`
	Description  string   `json:"description"`
	Choices      []string `json:"choices,omitempty"`
}

// DefinitionInput describes a default input. An empty TimeFrame uses the decision timeframe.
type DefinitionInput struct {
	Source    string   `json:"source"`
	TimeFrame string   `json:"timeframe,omitempty"`
	Fields    []string `json:"fields"`
}

type DefinitionMetadata struct {
	ID               string                `json:"id"`
	Name             string                `json:"name"`
	Version          string                `json:"version,omitempty"`
	Parameters       []DefinitionParameter `json:"parameters,omitempty"`
	DataRequirements []DefinitionInput     `json:"data_requirements,omitempty"`
}

// Written only by explicit metadata registration, under the definitions lock.
var definitionMetadata map[string]DefinitionMetadata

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
func RegisterDefinitionMetadata(name string, metadata DefinitionMetadata) error {
	if strings.TrimSpace(metadata.Version) == "" {
		return fmt.Errorf("runner: definition %q metadata requires a version", name)
	}
	names := make(map[string]bool, len(metadata.Parameters))
	for _, param := range metadata.Parameters {
		if param.Name == "" || names[param.Name] || param.Path == "" {
			return fmt.Errorf("runner: definition %q metadata needs unique parameter names and YAML paths", name)
		}
		names[param.Name] = true
		switch param.Type {
		case "integer", "number", "boolean", "string":
		default:
			return fmt.Errorf("runner: invalid declaration type %q", param.Type)
		}
		switch param.Default.(type) {
		case nil, bool, string, int, int64, float64:
		default:
			return fmt.Errorf("runner: parameter %q default must be a scalar", param.Name)
		}
	}
	definitions.Lock()
	defer definitions.Unlock()
	if definitions.builders[name] == nil || name == "momentum-vol" || definitionMetadata[name].ID != "" {
		return fmt.Errorf("runner: definition %q must be registered without existing metadata", name)
	}
	if definitionMetadata == nil {
		definitionMetadata = make(map[string]DefinitionMetadata)
	}
	metadata.Name, metadata.ID = name, "factor:"+name
	definitionMetadata[name] = cloneDefinitionMetadata(metadata)
	return nil
}

// DescribeDefinition looks up a registered name, including older registrations
// that have no explicit declaration.
func DescribeDefinition(name string) (DefinitionMetadata, bool) {
	if name == "momentum-vol" {
		return momentumVolMetadata(), true
	}
	definitions.RLock()
	defer definitions.RUnlock()
	if definitions.builders[name] == nil {
		return DefinitionMetadata{}, false
	}
	if metadata, ok := definitionMetadata[name]; ok {
		return cloneDefinitionMetadata(metadata), true
	}
	return DefinitionMetadata{ID: "factor:" + name, Name: name}, true
}

func cloneDefinitionMetadata(metadata DefinitionMetadata) DefinitionMetadata {
	metadata.Parameters = slices.Clone(metadata.Parameters)
	for i := range metadata.Parameters {
		p := &metadata.Parameters[i]
		p.Choices = slices.Clone(p.Choices)
		if p.Minimum != nil {
			minimum := *p.Minimum
			p.Minimum = &minimum
		}
		if p.Maximum != nil {
			maximum := *p.Maximum
			p.Maximum = &maximum
		}
	}
	metadata.DataRequirements = slices.Clone(metadata.DataRequirements)
	for i := range metadata.DataRequirements {
		input := &metadata.DataRequirements[i]
		input.Fields = slices.Clone(input.Fields)
	}
	return metadata
}
