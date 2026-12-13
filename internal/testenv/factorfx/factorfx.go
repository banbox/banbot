// Package factorfx holds the factor-archive YAML fixtures shared by the command-line and entry tests.
package factorfx

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

// RealTempDir is t.TempDir with symlinks resolved: the config loaders report
// canonical paths, and on macOS the default TMPDIR lives behind /var -> /private/var.
func RealTempDir(t testing.TB) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func FactorYAMLFixture(t testing.TB) (string, string) {
	t.Helper()
	dir := RealTempDir(t)
	archive := filepath.Join(dir, "data.gob")
	store, _ := fstore.NewVersionStore(100)
	const hour int64 = 3600000
	for bar := int64(1); bar <= 8; bar++ {
		for sid := int32(1); sid <= 4; sid++ {
			price := 100 + float64(sid)*float64(bar*bar)
			for _, source := range []string{"kline", "tick"} {
				at, timeframe, field := bar*hour, "1h", "close"
				if source == "tick" {
					at++
					timeframe, field = "event", "price"
				}
				if err := store.Put(fstore.VersionRecord{Series: orm.DataSeries{Source: source, Sid: sid, TimeMS: at - 1, EndMS: at, TimeFrame: timeframe, Closed: true, Values: map[string]any{field: price, "big": int64(9007199254740993), "nullable": nil}}, EventTime: at, AvailableAt: at, IngestedAt: at, Revision: 1, SourceVersion: "v1"}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if _, err := store.Export(archive); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "factor.yml")
	body := []byte("config_version: 2\nwallet_amounts: {USD: 10000}\nexecution: {mode: weights, funding_policy: explicit-zero}\nrun_policy:\n  - name: MomentumVol\n    engine: factor\n    run_timeframes: [1h]\n    params: {window: 2, k: 1}\n    factor:\n      archive: data.gob\n")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	return dir, path
}

// FactorEventsYAMLFixture is FactorYAMLFixture with an events-mode execution section that declares the four
// instruments of the archive.
func FactorEventsYAMLFixture(t testing.TB) (string, string) {
	t.Helper()
	dir, path := FactorYAMLFixture(t)
	var execution strings.Builder
	execution.WriteString("execution:\n  mode: weights\n  funding_policy: explicit-zero\n  margin_rate: '0.1'\n  max_account_margin: '1000000'\n  max_virtual_gross: '2000000'\n  strategy_gross_limit: '1000000'\n  instruments:\n")
	for sid := 1; sid <= 4; sid++ {
		fmt.Fprintf(&execution, "    %d: {id: %q, version: v1, valuation: linear_perpetual, settlement_currency: USD, quantity_step: '0.01', price_tick: '0.01', contract_size: '1', money_scale: 8}\n", sid, fmt.Sprintf("sid:%d", sid))
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	body = bytes.Replace(body, []byte("execution: {mode: weights, funding_policy: explicit-zero}\n"), []byte(execution.String()), 1)
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	return dir, path
}
