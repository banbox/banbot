package fstatarb

import (
	"context"
	"reflect"
	"testing"

	"github.com/banbox/banbot/factor/runner/runnertest"

	runner "github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/internal/defs"
)

func TestScanParametersValidatesAgainstDefinitionSchema(t *testing.T) {
	c := runnertest.ArchiveConfig(t, false)
	schema := c.DefinitionSchema()
	if _, ok := schema.Lookup("window"); !ok {
		t.Fatalf("momentum-vol schema lacks window: %v", schema.Names())
	}
	ctx := context.Background()
	if _, err := runner.ScanParameters(ctx, c, nil, []runner.ParamPoint{{Name: "a", Values: map[string]float64{"window": 5}}}, 0); err == nil {
		t.Fatal("scan without a trial budget accepted")
	}
	for name, values := range map[string]map[string]float64{
		"unknown":    {"bogus": 1},
		"below-min":  {"window": 1},
		"fractional": {"window": 5.5},
	} {
		if _, err := runner.ScanParameters(ctx, c, nil, []runner.ParamPoint{{Name: name, Values: values}}, 1); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	points := []runner.ParamPoint{{Name: "w3", Values: map[string]float64{"window": 3}}, {Name: "w5", Values: map[string]float64{"window": 5}}}
	if _, err := runner.ScanParameters(ctx, c, nil, append(points, runner.ParamPoint{Name: "w3", Values: nil}), 3); err == nil {
		t.Fatal("duplicate point name accepted")
	}
	results, err := runner.ScanParameters(ctx, c, nil, points, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0].Result.StrategyHash == results[1].Result.StrategyHash {
		t.Fatalf("points not isolated or not bound to their parameters: %+v", results)
	}
	if results[1].Values["window"] != 5 {
		t.Fatalf("values: %v", results[1].Values)
	}
}

func TestParamsDeclareSchemaFromReads(t *testing.T) {
	p := runner.Config{}.Params()
	_ = p.Int("window", 30)
	_ = p.Float("entry", 1.5)
	_ = p.Bool("dynamic", true)
	_ = p.Int("window", 99) // first declaration wins
	got := p.Declared()
	want := defs.Schema{
		{Name: "window", Type: defs.Integer, Path: "params.window", Default: 30},
		{Name: "entry", Type: defs.Number, Path: "params.entry", Default: 1.5},
		{Name: "dynamic", Type: defs.Boolean, Path: "params.dynamic", Default: true},
	}
	if len(got) != 3 {
		t.Fatalf("declared: %+v", got)
	}
	for i := range want {
		if !reflect.DeepEqual(got[i], want[i]) {
			t.Fatalf("declared[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestStatArbParamsRegistrationExposesDeclaredSchema(t *testing.T) {
	rg := runner.NewDefaultRegistry()
	err := RegisterResidualStatArbParams(rg, "schema-statarb", func(p *runner.Params) (ResidualStatArbSpec, error) {
		return ResidualStatArbSpec{Window: p.Int("window", 60), EntryS: p.Float("entry_s", 1.25)}, p.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	meta, ok := rg.DescribeDefinition("schema-statarb")
	if !ok || meta.Version != "1" || len(meta.Parameters) != 2 || meta.Parameters[0].Path != "params.window" {
		t.Fatalf("metadata: %+v %t", meta, ok)
	}
	// a described definition cannot be described again
	if err := rg.RegisterDefinitionMetadata("schema-statarb", runner.DefinitionMetadata{Version: "2"}); err == nil {
		t.Fatal("second description accepted")
	}
}
