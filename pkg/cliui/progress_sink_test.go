package cliui

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"
)

func TestProgressSinkJSONGolden(t *testing.T) {
	var out bytes.Buffer
	clock := time.UnixMilli(1_700_000_000_000)
	sink := NewProgressSink(&out, true, "", func() time.Time { return clock })
	sink("init", 0.25)
	clock = clock.Add(50 * time.Millisecond)
	sink("init", 0.3) // inside the throttle window: dropped
	clock = clock.Add(300 * time.Millisecond)
	sink("listMs", 0.5)
	clock = clock.Add(time.Millisecond)
	sink("run", 1) // the final line is never dropped
	const path = "testdata/progress_json.golden"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(path, out.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if out.String() != string(want) {
		t.Fatalf("progress JSON changed (UPDATE_GOLDEN=1 regenerates)\n got: %s\nwant: %s", out.String(), want)
	}
}

func TestProgressSinkTextKeepsThePrefixLine(t *testing.T) {
	var out bytes.Buffer
	sink := NewProgressSink(&out, false, "uiPrg", time.Now)
	sink("init", 0.5)
	if got := out.String(); got != "uiPrg: 0.5\n" || strings.Contains(got, "schema_version") {
		t.Fatalf("text line = %q", got)
	}
}

func TestProgressSinkDrivenByStagedPrg(t *testing.T) {
	var out bytes.Buffer
	prg := NewStagedPrg([]string{"a", "b"}, []float64{1, 1})
	prg.AddTrigger("", NewProgressSink(&out, true, "", time.Now))
	prg.SetProgress("a", 1)
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 1 || !strings.Contains(lines[0], `"phase":"a"`) || !strings.Contains(lines[0], `"pct":0.5`) || !strings.Contains(lines[0], `"done":500`) {
		t.Fatalf("lines = %q", lines)
	}
}

// A run that finishes inside one throttle interval still reports the end of its last stage as exactly 1.
func TestStagedPrgAlwaysReportsFinalStage(t *testing.T) {
	var got []float64
	prg := NewStagedPrg([]string{"a", "b", "c"}, []float64{1, 1, 1})
	prg.AddTrigger("", func(_ string, rate float64) { got = append(got, rate) })
	prg.SetProgress("a", 1)
	prg.SetProgress("b", 1) // inside the interval of the first notification: throttled
	prg.SetProgress("c", 0.5)
	prg.SetProgress("c", 1)
	if len(got) != 2 || got[len(got)-1] != 1 {
		t.Fatalf("notifications = %v, want the first stage and a final 1", got)
	}
}
