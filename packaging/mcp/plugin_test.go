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
	fields := map[string]string{"binary": "file", "project_dir": "directory", "data_dir": "directory"}
	if len(manifest.UserConfig) != len(fields) {
		t.Fatalf("unexpected configuration fields: %v", manifest.UserConfig)
	}
	for key, fieldType := range fields {
		option := manifest.UserConfig[key]
		if option.Type != fieldType || !option.Required || option.Default != nil {
			t.Errorf("%s must require an explicit %s path", key, fieldType)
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
