package config

import "testing"

// The unified loader decodes policies with mapstructure: an integer 0 must stay distinct from "unset" there and in
// the projection the time-series engine runs with.
func TestUnifiedMinTfScoreKeepsExplicitZero(t *testing.T) {
	unified, err := ParseSpec([]byte("run_policy:\n  - name: kept\n    min_tf_score: 0\n  - name: default\n"), "min_tf.yml", EnvExpandAll())
	if err != nil {
		t.Fatal(err)
	}
	cfg := unified.View()
	kept, plain := cfg.Policies[0], cfg.Policies[1]
	if kept.MinTfScore == nil || *kept.MinTfScore != 0 || kept.More["min_tf_score"] != nil || plain.MinTfScore != nil {
		t.Fatalf("min_tf_score = %v / %v", kept.MinTfScore, plain.MinTfScore)
	}
	if clone := kept.Clone(); clone.MinTfScore == kept.MinTfScore || *clone.MinTfScore != 0 {
		t.Fatal("clone shares or loses min_tf_score")
	}
}
