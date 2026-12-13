package research

import "testing"

func TestPortfolioPolicyDefinitionSchemaDrivesParams(t *testing.T) {
	def := PortfolioPolicyDefinition()
	if def.Name == "" || def.Version == "" || def.Build == nil || def.Schema.Check() != nil {
		t.Fatalf("incomplete definition: %+v", def)
	}
	base := PortfolioDefinition{Builder: "top-bottom-k-v1", K: 3, LongNotional: 0.5, ShortNotional: 0.5}
	next, err := base.WithParams(map[string]float64{"k": 5, "asset_cap": 0.2})
	if err != nil || next.K != 5 || next.AssetCap != 0.2 || base.K != 3 {
		t.Fatalf("with params: %+v, %v (base %+v)", next, err, base)
	}
	cfg, err := def.Build(next)
	if err != nil || cfg.Selection.LongK != 5 {
		t.Fatalf("build: %+v, %v", cfg, err)
	}
	for name, values := range map[string]map[string]float64{
		"unknown": {"nope": 1}, "fractional-k": {"k": 2.5}, "negative": {"asset_cap": -1}, "drift": {"drift_threshold": 1},
	} {
		if _, err := base.WithParams(values); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

func TestLedgerRecordsUseTheSharedTrialShape(t *testing.T) {
	ledger, err := OpenTrialLedger(t.TempDir()+"/trials.jsonl", 4)
	if err != nil {
		t.Fatal(err)
	}
	id, err := ledger.Append(Trial{Name: "rotation", ManifestID: "m", AlgorithmVersion: "v1", TrainStart: 1, TrainEnd: 10, SampleCutoff: 10,
		AvailableAt: 11, Scans: 1, Parameters: map[string]float64{"k": 3}, Metrics: map[string]float64{"net": .2}, OutOfSample: map[string]float64{"net": .1}})
	if err != nil {
		t.Fatal(err)
	}
	rows := ledger.Records()
	if len(rows) != 1 || rows[0].ID != id || rows[0].Group != "rotation" || rows[0].StartMS != 1 || rows[0].EndMS != 10 ||
		rows[0].Params["k"] != 3 || rows[0].Metrics.Extra["net"] != .2 || rows[0].OutOfSample["net"] != .1 || rows[0].Status != "ok" {
		t.Fatalf("record: %+v", rows)
	}
}
