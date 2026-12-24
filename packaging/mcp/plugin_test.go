package main

import (
	"encoding/json"
	"os"
	"reflect"
	"regexp"
	"testing"
)

func TestPluginLaunchConfig(t *testing.T) {
	var manifest struct {
		Name       string
		Version    string
		UserConfig map[string]struct {
			Type     string
			Required bool
			Default  any
		}
	}
	readJSON(t, "claude-plugin/.claude-plugin/plugin.json", &manifest)
	if manifest.Name != "banbot" || !regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+$`).MatchString(manifest.Version) {
		t.Fatalf("invalid plugin identity %q at version %q", manifest.Name, manifest.Version)
	}
	// Every option is optional: the binary defaults to PATH, empty directories are detected by `bot mcp`.
	fields := map[string]string{"binary": "string", "project_dir": "directory", "data_dir": "directory"}
	defaults := map[string]any{"binary": "banbot", "project_dir": "", "data_dir": ""}
	if len(manifest.UserConfig) != len(fields) {
		t.Fatalf("unexpected configuration fields: %v", manifest.UserConfig)
	}
	for key, fieldType := range fields {
		option := manifest.UserConfig[key]
		if option.Type != fieldType || option.Required || option.Default != defaults[key] {
			t.Errorf("%s must be an optional %s with default %q", key, fieldType, defaults[key])
		}
	}

	var config map[string]map[string]map[string]any
	readJSON(t, "claude-plugin/.mcp.json", &config)
	want := map[string]map[string]map[string]any{
		"mcpServers": {
			"banbot-research": {
				"type":    "stdio",
				"command": "${user_config.binary}",
				"args": []any{
					"mcp", "--read-only",
					"--project-dir", "${user_config.project_dir}",
					"--datadir", "${user_config.data_dir}",
				},
			},
		},
	}
	if !reflect.DeepEqual(config, want) {
		t.Fatalf("expected only the local read-only stdio launch, got %#v", config)
	}
}

func readJSON(t *testing.T, file string, dest any) {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, dest); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
}

// The repository root marketplace is what `claude plugin install banbot --marketplace banbox/banbot` reads.
func TestMarketplaceListsThePlugin(t *testing.T) {
	var market struct {
		Name    string
		Owner   struct{ Name string }
		Plugins []struct{ Name, Source string }
	}
	readJSON(t, "../../.claude-plugin/marketplace.json", &market)
	if market.Name != "banbot" || market.Owner.Name == "" || len(market.Plugins) != 1 ||
		market.Plugins[0].Name != "banbot" || market.Plugins[0].Source != "./packaging/mcp/claude-plugin" {
		t.Fatalf("unexpected marketplace: %+v", market)
	}
	if _, err := os.Stat("../../" + market.Plugins[0].Source + "/.claude-plugin/plugin.json"); err != nil {
		t.Fatal(err)
	}
}
