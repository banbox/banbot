package datadir

import (
	"os"
	"path/filepath"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestInitDataDirAtUsesExplicitDirectory(t *testing.T) {
	dir := t.TempDir()
	if err := InitDataDirAt(dir); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"config.yml", "config.local.yml", "zh-CN/messages.json", "en-US/messages.json"} {
		if _, err := os.Stat(filepath.Join(dir, path)); err != nil {
			t.Fatalf("missing initialized %s: %v", path, err)
		}
	}
}

func TestEmbeddedConfigDeclaresDisplayLanguage(t *testing.T) {
	var cfg map[string]interface{}
	if err := yaml.Unmarshal(ConfigTemplate(), &cfg); err != nil {
		t.Fatalf("parse embedded config: %v", err)
	}
	if got := cfg["show_lang_code"]; got != "en-US" {
		t.Fatalf("show_lang_code = %v, want en-US", got)
	}
}
