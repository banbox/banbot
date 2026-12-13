package runner

import (
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/research"
)

func TestDefinitionMetadataOwnsItsValues(t *testing.T) {
	const name = "metadata-test"
	called := false
	rg := NewDefaultRegistry()
	if err := rg.RegisterDefinition(name, func(Config) (*fcore.Plan, research.ComboSpec, error) {
		called = true
		return nil, research.ComboSpec{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	legacy, ok := rg.DescribeDefinition(name)
	if !ok || legacy.ID != "factor:"+name || legacy.Version != "" {
		t.Fatalf("legacy lookup: %+v, %t", legacy, ok)
	}
	minimum, maximum := 1.0, 10.0
	metadata := DefinitionMetadata{
		Version: "v2",
		Parameters: []DefinitionParameter{
			{Name: "n", Type: "integer", Path: "params.n", Default: 2, Minimum: &minimum, Maximum: &maximum},
			{Name: "panel", Type: "string", Path: "research.panel", Choices: []string{"all", "none"}},
		},
		DataRequirements: []DefinitionInput{{Source: "kline", Fields: []string{"close"}}},
	}
	if err := rg.RegisterDefinitionMetadata(name, metadata); err != nil {
		t.Fatal(err)
	}
	minimum, maximum = 0, 20
	metadata.Parameters[1].Choices[0] = "caller change"
	got, ok := rg.DescribeDefinition(name)
	if !ok || got.Version != "v2" || *got.Parameters[0].Minimum != 1 ||
		*got.Parameters[0].Maximum != 10 || got.Parameters[1].Choices[0] != "all" {
		t.Fatalf("registered metadata: %+v, %t", got, ok)
	}
	got.DataRequirements[0].Fields[0] = "caller change"
	second, _ := rg.DescribeDefinition(name)
	if second.DataRequirements[0].Fields[0] != "close" || called {
		t.Fatalf("lookup mutated declaration or called builder: %+v", second)
	}
}
