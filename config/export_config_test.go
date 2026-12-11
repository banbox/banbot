package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGetExportConfigVenueAndLegacyKeys(t *testing.T) {
	dir := t.TempDir()
	write := func(body string) string {
		path := filepath.Join(dir, "export.yml")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	cfg, err := GetExportConfig(write("klines:\n  - venue: binance\n    market: perp\n    time_range: 20240101-20250101\ncalendars:\n  - venue: XNAS\n    time_range: 20240101-20250101\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Klines[0].Venue != "binance" || cfg.Klines[0].Market != "perp" || cfg.Calendars[0].Venue != "XNAS" {
		t.Fatalf("parsed = %+v %+v", cfg.Klines[0].MarketRange, cfg.Calendars[0])
	}
	for _, body := range []string{
		"klines:\n  - exchange: binance\n    time_range: 20240101-20250101\n",
		"adj_factors:\n  - exg_real: XNAS\n    time_range: 20240101-20250101\n",
		"calendars:\n  - exchange: binance\n    time_range: 20240101-20250101\n",
	} {
		if _, err := GetExportConfig(write(body)); err == nil || !strings.Contains(err.Error(), "venue") {
			t.Fatalf("legacy export file %q was accepted: %v", body, err)
		}
	}
}
