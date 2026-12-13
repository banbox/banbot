package entry

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
)

func TestFactorResearchCLIRealArchiveStreamsValidJSON(t *testing.T) {
	_, configPath := factorYAMLFixture(t)
	var out bytes.Buffer
	process := Process{Load: config.LoadOptions{NoDefault: true, Configs: config.ArrString{configPath}}}
	if err := Research(context.Background(), RunOptions{Process: process}, &out); err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte{'\n'})
	if len(lines) < 10 {
		t.Fatalf("no streaming panels/metrics: %s", out.String())
	}
	for _, line := range lines {
		if !json.Valid(line) {
			t.Fatalf("invalid JSON/NaN: %s", line)
		}
	}
	var result runner.Result
	if err := json.Unmarshal(lines[len(lines)-1], &result); err != nil {
		t.Fatal(err)
	}
	if result.Decisions != 8 || result.Executions == 0 || result.StrategyHash == "" || len(result.Manifest.Snapshots) != 1 {
		t.Fatalf("CLI failed to run real archive: %+v", result)
	}
}
