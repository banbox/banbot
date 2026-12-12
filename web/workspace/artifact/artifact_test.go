package artifact

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
)

func kindOf(err error) Kind {
	var failure *Error
	if errors.As(err, &failure) {
		return failure.Kind
	}
	return 0
}

func distinct(n int) []float64 {
	values := make([]float64, n)
	for i := range values {
		values[i] = float64(i)
	}
	return values
}

func TestExpandGridBounds(t *testing.T) {
	rows, err := ExpandGrid(map[string][]float64{"a": {1, 2}, "b": {3, 4, 5}})
	if err != nil || len(rows) != 6 || rows[0]["a"] != 1 || rows[0]["b"] != 3 || rows[5]["a"] != 2 || rows[5]["b"] != 5 {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
	for name, grid := range map[string]map[string][]float64{
		"empty":     {},
		"duplicate": {"a": {1, 1}},
		"too large": {"a": distinct(GridLimit + 1)},
		"product":   {"a": distinct(9), "b": distinct(9)},
		"no values": {"a": nil},
		"blank":     {" ": {1}},
	} {
		if _, err := ExpandGrid(grid); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestGridYAMLTargetsTimeSeriesPolicies(t *testing.T) {
	raw := []byte("run_policy:\n  - name: a\n    params: {lookback: 5}\n")
	out, err := GridYAML(raw, map[string]float64{"lookback": 9})
	if err != nil || !strings.Contains(string(out), "lookback: 9") {
		t.Fatalf("out=%s err=%v", out, err)
	}
	for _, field := range []string{"run_policy.1.params.x", "run_policy.0.x", "run_policy.-1.params.x"} {
		if _, err := GridYAML(raw, map[string]float64{field: 1}); err == nil {
			t.Errorf("%s accepted", field)
		}
	}
	two := []byte("run_policy:\n  - {name: a}\n  - {name: b}\n")
	if _, err := GridYAML(two, map[string]float64{"lookback": 1}); err == nil {
		t.Error("bare name over two policies accepted")
	}
	factor := []byte("run_policy:\n  - {name: a, engine: factor}\n")
	if _, err := GridYAML(factor, map[string]float64{"lookback": 1}); err == nil {
		t.Error("factor policy accepted")
	}
}

func TestValidateRuns(t *testing.T) {
	ok := Run{Configs: map[string]string{"b.yml": "x: 1", "a.yml": "y: 2"}}
	runs := []Run{ok}
	if err := ValidateRuns(runs); err != nil || strings.Join(runs[0].Paths, ",") != "a.yml,b.yml" {
		t.Fatalf("paths=%v err=%v", runs[0].Paths, err)
	}
	for name, runs := range map[string][]Run{
		"none":     nil,
		"absolute": {{Configs: map[string]string{"/etc/x.yml": "a: 1"}}},
		"parent":   {{Configs: map[string]string{"../x.yml": "a: 1"}}},
		"ext":      {{Configs: map[string]string{"x.txt": "a: 1"}}},
		"empty":    {{Configs: map[string]string{"x.yml": " "}}},
		"path":     {{Configs: map[string]string{"x.yml": "a: 1"}, Paths: []string{"y.yml"}}},
		"huge":     {{Configs: map[string]string{"x.yml": strings.Repeat("a", ConfigLimit+1)}}},
		"too many": make([]Run, GridLimit+1),
	} {
		if err := ValidateRuns(runs); kindOf(err) != Invalid {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestPublicConfigRedactsSecrets(t *testing.T) {
	text, err := PublicConfig([]byte(`
stake_amount: 10
run_policy: [{name: a, params: {apiToken: hide, path: /private/x, note: ok}}]
database: {url: postgres://user:pw@host/db}
markets: {spot: {venue: binance, proxy: http://secret, quote: USDT}}
`))
	if err != nil {
		t.Fatal(err)
	}
	for _, leaked := range []string{"hide", "/private", "postgres", "secret", "proxy"} {
		if strings.Contains(text, leaked) {
			t.Errorf("%q leaked: %s", leaked, text)
		}
	}
	for _, kept := range []string{"stake_amount", "note: ok", "venue: binance", "<redacted>"} {
		if !strings.Contains(text, kept) {
			t.Errorf("%q missing: %s", kept, text)
		}
	}
	if _, err := PublicConfig([]byte("- not a map")); kindOf(err) != Unavailable {
		t.Errorf("list config: %v", err)
	}
}

func TestOpenDirRefusesSymlinksAndEscapes(t *testing.T) {
	base, outside := t.TempDir(), t.TempDir()
	if err := os.MkdirAll(filepath.Join(base, "task", "run"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(base, "link")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if sub, err := OpenDir(root, "task/run"); err != nil {
		t.Fatal(err)
	} else {
		sub.Close()
	}
	for _, rel := range []string{"link", "../x", "/abs", "task/../../x"} {
		if _, err := OpenDir(root, rel); err == nil {
			t.Errorf("%q opened", rel)
		}
	}
	if _, err := OpenDir(root, "missing"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing dir: %v", err)
	}
}

func TestReadFileLimitsAndRegularFiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "big.json"), []byte(strings.Repeat("x", 100)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "big.json"), filepath.Join(dir, "alias.json")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if raw, err := ReadFile(root, "big.json", 100); err != nil || len(raw) != 100 {
		t.Fatalf("raw=%d err=%v", len(raw), err)
	}
	if _, err := ReadFile(root, "big.json", 99); kindOf(err) != Unavailable {
		t.Errorf("oversize: %v", err)
	}
	if _, err := ReadFile(root, "alias.json", 100); kindOf(err) != Forbidden {
		t.Errorf("symlink: %v", err)
	}
	if _, err := ReadFile(root, "none.json", 100); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing: %v", err)
	}
}

func TestReadyClassifiesTaskStatus(t *testing.T) {
	for status, want := range map[int64]Kind{
		ormu.BtStatusInit: InProgress, ormu.BtStatusRunning: InProgress, ormu.BtStatusDone: 0,
		ormu.BtStatusFail: NotFound, cancelledStatus: NotFound,
	} {
		if got := kindOf(Ready(&ormu.Task{Status: status}, false)); got != want {
			t.Errorf("status %d: kind %d want %d", status, got, want)
		}
	}
	if err := Ready(&ormu.Task{Status: ormu.BtStatusFail}, true); err != nil {
		t.Errorf("failed run with allowFailed: %v", err)
	}
}
