package entry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/factor/screen"
)

// screenFixture is the archive fixture (4 instruments, close = 100 + sid*bar^2 on 8 hourly bars) with an
// expressions policy and a screen funnel appended.
func screenFixture(t *testing.T, screenYAML string) string {
	t.Helper()
	_, path := factorYAMLFixture(t)
	raw, _ := os.ReadFile(path)
	body := strings.Replace(string(raw), "name: MomentumVol", "name: Screened", 1) + `      expressions:
        schema_version: 1
        timeframe: 1h
        bindings:
          kline: {source: kline, timeframe: 1h}
        outputs:
          momentum: "cs.zscore(ts.return(kline.close, 1))"
` + screenYAML
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

type screenDecision struct {
	At       int64
	Report   screen.Report
	Targets  map[int32]float64
	Diagnose []string
}

// screenDecisions replays the policy and returns the funnel report of every decision (from the events stream).
func screenDecisions(t *testing.T, path string) []screenDecision {
	t.Helper()
	process := Process{Load: config.LoadOptions{NoDefault: true, Configs: config.ArrString{path}}}
	var out bytes.Buffer
	if err := Research(context.Background(), RunOptions{Process: process}, &out); err != nil {
		t.Fatal(err)
	}
	return parseScreenDecisions(t, out.Bytes())
}

func parseScreenDecisions(t *testing.T, stream []byte) []screenDecision {
	t.Helper()
	var got []screenDecision
	for _, line := range bytes.Split(stream, []byte{'\n'}) {
		if !bytes.HasPrefix(line, []byte(`{"Kind":"decision"`)) {
			continue
		}
		var event struct {
			DecisionTime int64
			Diagnostics  []struct{ Code, Detail string }
			Targets      map[int32]float64
		}
		if err := json.Unmarshal(line, &event); err != nil {
			t.Fatal(err)
		}
		d := screenDecision{At: event.DecisionTime, Targets: event.Targets}
		for _, diag := range event.Diagnostics {
			if diag.Code == screen.DiagnosticCode {
				if err := json.Unmarshal([]byte(diag.Detail), &d.Report); err != nil {
					t.Fatal(err)
				}
				d.Diagnose = append(d.Diagnose, diag.Code)
			}
		}
		got = append(got, d)
	}
	return got
}

func TestScreenFunnelNarrowsThePortfolioUniverse(t *testing.T) {
	path := screenFixture(t, `      screen:
        detail: true
        steps:
          - {name: high, expr: "kline.close > 110"}
        rank: {expr: "kline.close", order: desc}
        top: 3
`)
	decisions := screenDecisions(t, path)
	if len(decisions) != 8 {
		t.Fatalf("decisions = %d", len(decisions))
	}
	sawFunnel := false
	for _, d := range decisions {
		if len(d.Diagnose) != 1 {
			t.Fatalf("decision %d lacks the funnel diagnostic: %+v", d.At, d)
		}
		r := d.Report
		if len(r.Steps) != 3 || r.Steps[0].Name != "candidates" || r.Steps[1].Name != "high" || r.Steps[2].Name != "rank" {
			t.Fatalf("steps = %+v", r.Steps)
		}
		// the report counts follow the data: close_i = 100 + sid*bar^2 at bar b (decision b-th hour)
		bar := d.At / 3600000
		var want []int32
		for sid := int32(1); sid <= 4; sid++ {
			if 100+float64(sid)*float64(bar*bar) > 110 {
				want = append(want, sid)
			}
		}
		slices.Reverse(want) // rank desc by close = higher sid first
		if len(want) > 3 {
			want = want[:3]
		}
		if !slices.Equal(r.Selected, append([]int32{}, want...)) && !(len(want) == 0 && len(r.Selected) == 0) {
			t.Fatalf("bar %d: selected %v, want %v (%+v)", bar, r.Selected, want, r.Steps)
		}
		for sid := range d.Targets {
			if !slices.Contains(r.Selected, sid) {
				t.Fatalf("bar %d: target %d is outside the funnel selection %v", bar, sid, r.Selected)
			}
		}
		sawFunnel = sawFunnel || len(r.Selected) >= 2 && len(d.Targets) > 0
	}
	if !sawFunnel {
		t.Fatal("no decision reached a portfolio through the funnel")
	}
}

func TestScreenRejectsBadConfigurations(t *testing.T) {
	for name, yaml := range map[string]string{
		"top without rank": "      screen:\n        steps: [{name: a, expr: \"kline.close > 1\"}]\n        top: 2\n",
		"bad expression":   "      screen:\n        steps: [{name: a, expr: \"kline.close >\"}]\n",
		"unknown key":      "      screen:\n        steps: [{name: a, expr: \"kline.close > 1\", typo: 1}]\n",
		"unknown order":    "      screen:\n        rank: {expr: \"kline.close\", order: up}\n        top: 1\n",
	} {
		path := screenFixture(t, yaml)
		spec, err := loadFactorYAMLSpec([]string{path})
		if err == nil {
			_, err = buildFactorConfigs(spec, runner.Research)
		}
		if err == nil {
			t.Fatalf("%s: want an error", name)
		}
	}
}

const hourMS = int64(3600000)

func rfc3339(ms int64) string { return time.UnixMilli(ms).UTC().Format(time.RFC3339) }

func screenProcess(path string) RunOptions {
	return RunOptions{Process: Process{Load: config.LoadOptions{NoDefault: true, Configs: config.ArrString{path}}}}
}

// The preview and the run select the same names: the funnel of `screen --asof T` equals the funnel report the run
// itself wrote for the decision at T, step by step, and the preview reads nothing after T.
func TestScreenPreviewEqualsTheRun(t *testing.T) {
	path := screenFixture(t, `      screen:
        steps:
          - {name: high, expr: "kline.close > 110"}
        rank: {expr: "kline.close", order: desc}
        top: 2
`)
	run := screenDecisions(t, path)
	for _, d := range run {
		bar := d.At / hourMS
		preview, err := QueryScreen(context.Background(), screenProcess(path), ScreenRequest{AsOf: rfc3339(d.At), From: rfc3339(hourMS)})
		if err != nil {
			t.Fatalf("bar %d: %v", bar, err)
		}
		if preview.DecisionTimeMS != d.At || preview.AsOfMS != d.At || preview.Policy != "Screened" || preview.SchemaVersion != ScreenPreviewSchemaVersion {
			t.Fatalf("bar %d: preview header %+v", bar, preview)
		}
		var got []int32
		for _, n := range preview.Selected {
			got = append(got, n.SID)
		}
		if !slices.Equal(got, append([]int32{}, d.Report.Selected...)) {
			t.Fatalf("bar %d: preview selects %v, the run %v", bar, got, d.Report.Selected)
		}
		if len(preview.Steps) != len(d.Report.Steps) {
			t.Fatalf("bar %d: steps %d vs %d", bar, len(preview.Steps), len(d.Report.Steps))
		}
		for i, s := range preview.Steps {
			w := d.Report.Steps[i]
			if s.Name != w.Name || s.Remaining != w.Remaining || s.Dropped != w.Dropped || s.Invalid != w.Invalid || len(s.Names) != w.Remaining {
				t.Fatalf("bar %d step %d: preview %+v, run %+v", bar, i, s, w)
			}
		}
	}
	// an as-of between two decisions reads the earlier one; before the first decision there is none
	mid, err := QueryScreen(context.Background(), screenProcess(path), ScreenRequest{AsOf: rfc3339(5*hourMS + hourMS/2), From: rfc3339(hourMS)})
	if err != nil || mid.DecisionTimeMS != 5*hourMS {
		t.Fatalf("mid-bar as-of: %+v %v", mid, err)
	}
	if _, err := QueryScreen(context.Background(), screenProcess(path), ScreenRequest{AsOf: rfc3339(hourMS / 2), From: rfc3339(hourMS / 4)}); !errors.Is(err, ErrNoDecision) {
		t.Fatalf("before the first decision: %v", err)
	}
	// a policy without a screen section is a typed error
	plain := screenFixture(t, "")
	if _, err := QueryScreen(context.Background(), screenProcess(plain), ScreenRequest{AsOf: rfc3339(3 * hourMS)}); !errors.Is(err, ErrNoScreen) {
		t.Fatalf("no screen: %v", err)
	}
}

type panelRow struct {
	TimeMS   int64
	SID      int32
	Column   string
	Value    *float64
	Validity string
}

func panelByProduct(t *testing.T, path string) []panelRow {
	t.Helper()
	var out bytes.Buffer
	if err := Research(context.Background(), RunOptions{Process: screenProcess(path).Process}, &out); err != nil {
		t.Fatal(err)
	}
	var rows []panelRow
	for _, line := range bytes.Split(out.Bytes(), []byte{'\n'}) {
		if !bytes.HasPrefix(line, []byte(`{"SnapshotID"`)) {
			continue
		}
		var r struct {
			DecisionTime int64
			SID          int32
			Column       string
			Value        *float64
			Validity     string
		}
		if err := json.Unmarshal(line, &r); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, panelRow{r.DecisionTime, r.SID, r.Column, r.Value, r.Validity})
	}
	return rows
}

// factor-values returns exactly the panel rows the replay writes as its by-product, restricted to the requested
// instruments and window (cross-sectional columns still see the whole pool).
func TestFactorValuesEqualTheReplayByProduct(t *testing.T) {
	path := screenFixture(t, "")
	all := panelByProduct(t, path)
	if len(all) == 0 {
		t.Fatal("the replay wrote no panel rows")
	}
	got, err := QueryFactorValues(context.Background(), screenProcess(path), FactorValuesRequest{SIDs: []int32{3, 1, 9}, From: rfc3339(3 * hourMS), To: rfc3339(6 * hourMS)})
	if err != nil {
		t.Fatal(err)
	}
	var want []panelRow
	for _, r := range all {
		if (r.SID == 1 || r.SID == 3) && r.TimeMS >= 3*hourMS && r.TimeMS <= 6*hourMS {
			want = append(want, r)
		}
	}
	if len(want) == 0 || len(got.Rows) != len(want) {
		t.Fatalf("rows = %d, by-product %d", len(got.Rows), len(want))
	}
	for i, r := range got.Rows {
		w := want[i]
		same := r.TimeMS == w.TimeMS && r.SID == w.SID && r.Column == w.Column && r.Validity.String() == w.Validity && (r.Value == nil) == (w.Value == nil)
		if same && r.Value != nil {
			same = *r.Value == *w.Value // bit-identical: the same session code path
		}
		if !same {
			t.Fatalf("row %d: %+v differs from the by-product %+v", i, r, w)
		}
	}
	if got.SchemaVersion != FactorValuesSchemaVersion || got.Policy != "Screened" || !slices.Equal(got.MissingSIDs, []int32{9}) || !slices.Contains(got.Columns, "momentum") || got.Symbols[1] == "" {
		t.Fatalf("header = %+v", got)
	}
	if got.FromMS != 3*hourMS || got.ToMS != 6*hourMS {
		t.Fatalf("window = %d..%d", got.FromMS, got.ToMS)
	}
}

func TestFactorValuesBounds(t *testing.T) {
	path := screenFixture(t, "")
	ask := func(req FactorValuesRequest) error {
		_, err := QueryFactorValues(context.Background(), screenProcess(path), req)
		return err
	}
	var bounds *BoundsError
	err := ask(FactorValuesRequest{SIDs: []int32{1}, From: rfc3339(hourMS), To: rfc3339(8 * hourMS), MaxRows: 3})
	if !errors.As(err, &bounds) || bounds.Bound != "rows" || bounds.Limit != 3 {
		t.Fatalf("rows bound: %v", err)
	}
	err = ask(FactorValuesRequest{SIDs: []int32{1}, From: rfc3339(hourMS), To: rfc3339(8 * hourMS), MaxSpanMS: 2 * hourMS})
	if !errors.As(err, &bounds) || bounds.Bound != "time_span" || bounds.Limit != 2*hourMS || bounds.Got != 7*hourMS {
		t.Fatalf("span bound: %v", err)
	}
	many := make([]int32, MaxFactorValuesSIDs+1)
	for i := range many {
		many[i] = int32(i + 1)
	}
	if err = ask(FactorValuesRequest{SIDs: many, From: rfc3339(hourMS), To: rfc3339(2 * hourMS)}); !errors.As(err, &bounds) || bounds.Bound != "sids" {
		t.Fatalf("sids bound: %v", err)
	}
	if err = ask(FactorValuesRequest{SIDs: []int32{1}, From: rfc3339(hourMS), To: rfc3339(2 * hourMS), MaxRows: HardFactorValuesRows + 1}); !errors.As(err, &bounds) || bounds.Bound != "rows" || bounds.Limit != HardFactorValuesRows {
		t.Fatalf("hard row cap: %v", err)
	}
	for name, req := range map[string]FactorValuesRequest{
		"no sid":     {From: rfc3339(hourMS), To: rfc3339(2 * hourMS)},
		"no window":  {SIDs: []int32{1}},
		"reversed":   {SIDs: []int32{1}, From: rfc3339(5 * hourMS), To: rfc3339(2 * hourMS)},
		"bad policy": {SIDs: []int32{1}, From: rfc3339(hourMS), To: rfc3339(2 * hourMS), Policy: "nope"},
	} {
		if err := ask(req); err == nil || errors.As(err, &bounds) {
			t.Fatalf("%s: err = %v", name, err)
		}
	}
	var unknown *UnknownPolicyError
	if err := ask(FactorValuesRequest{SIDs: []int32{1}, From: rfc3339(hourMS), To: rfc3339(2 * hourMS), Policy: "nope"}); !errors.As(err, &unknown) {
		t.Fatalf("unknown policy: %v", err)
	}
}
