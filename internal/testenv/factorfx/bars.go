package factorfx

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

// BarsFixture describes a factor archive of consecutive bars on a real calendar: four instruments, close =
// 100 + sid*bar^2, one bar every TimeFrame from StartMS (bar i covers [StartMS+i*step, StartMS+(i+1)*step)).
type BarsFixture struct {
	TimeFrame string // timeframe of the stored bars ("1h" or "1d")
	// PolicyTF is the decision timeframe of the policy and of its kline binding (default TimeFrame); a coarser one
	// makes the engine aggregate the stored bars.
	PolicyTF string
	StepMS   int64 // length of one bar
	StartMS  int64 // open time of the first bar
	Bars     int
}

// BarsYAMLFixture writes the archive and a configuration whose expression policy `Screened` decides once per bar
// of f.TimeFrame and carries a screen funnel; it returns the configuration path.
func BarsYAMLFixture(t testing.TB, f BarsFixture) string {
	t.Helper()
	if f.PolicyTF == "" {
		f.PolicyTF = f.TimeFrame
	}
	dir := RealTempDir(t)
	store, _ := fstore.NewVersionStore(f.Bars*4 + 16)
	for bar := int64(0); bar < int64(f.Bars); bar++ {
		for sid := int32(1); sid <= 4; sid++ {
			price := 100 + float64(sid)*float64(bar*bar)
			start := f.StartMS + bar*f.StepMS
			end := start + f.StepMS
			series := orm.DataSeries{Source: "kline", Sid: sid, TimeMS: start, EndMS: end, TimeFrame: f.TimeFrame, Closed: true, Values: map[string]any{"close": price}}
			if err := store.Put(fstore.VersionRecord{Series: series, EventTime: end, AvailableAt: end, IngestedAt: end, Revision: 1, SourceVersion: "v1"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := store.Export(filepath.Join(dir, "data.gob")); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "factor.yml")
	body := fmt.Sprintf(`config_version: 2
wallet_amounts: {USD: 10000}
execution: {mode: weights, funding_policy: explicit-zero}
run_policy:
  - name: Screened
    engine: factor
    run_timeframes: [%[1]s]
    params: {window: 2, k: 1}
    factor:
      archive: data.gob
      expressions:
        schema_version: 1
        timeframe: %[1]s
        bindings:
          kline: {source: kline, timeframe: %[1]s}
        outputs:
          momentum: "cs.zscore(ts.return(kline.close, 1))"
      screen:
        steps:
          - {name: high, expr: "kline.close > 110"}
        rank: {expr: "kline.close", order: desc}
        top: 2
`, f.PolicyTF)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
