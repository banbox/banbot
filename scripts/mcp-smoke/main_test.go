package main

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestOfflineFixture(t *testing.T) {
	dir := t.TempDir()
	market := filepath.Join(dir, "markets.json")
	config := filepath.Join(dir, "config.yml")
	raw, err := yaml.Marshal(map[string]any{
		"exchange": map[string]any{"name": "fixture", "fixture": map[string]any{
			"market_snapshot": "@markets.json", "market_snapshot_sha256": fmt.Sprintf("%x", sha256.Sum256([]byte("{}"))),
		}},
		"database": map[string]string{"url": "postgres://127.0.0.1:8812/local"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(config, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadFixture(config); !errors.Is(err, errSkip) {
		t.Fatalf("missing snapshot should skip: %v", err)
	}
	if err := os.WriteFile(market, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	loaded, err := loadFixture(config)
	if err != nil {
		t.Fatal(err)
	}
	var settings struct {
		NoDownload bool `yaml:"bt_no_kline_download"`
	}
	if err := yaml.Unmarshal([]byte(loaded.Config), &settings); err != nil || !settings.NoDownload {
		t.Fatalf("smoke must disable downloads: %+v (%v)", settings, err)
	}
}

func TestLocalDatabase(t *testing.T) {
	if addr, err := localDatabase("postgres://user@[::1]:8812/db"); addr != "[::1]:8812" || err != nil {
		t.Fatalf("bad loopback address %q: %v", addr, err)
	}
	for _, dsn := range []string{"postgres://external.invalid/db", "postgres://localhost/db?host=external.invalid"} {
		if _, err := localDatabase(dsn); err == nil {
			t.Fatalf("remote address was accepted: %s", dsn)
		}
	}
}
