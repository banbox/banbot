package config

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// UPDATE_CONFIG_DOCS=1 go test ./config -run TestGeneratedConfig rewrites the generated files.
func updateDocs() bool { return os.Getenv("UPDATE_CONFIG_DOCS") == "1" }

func TestGeneratedConfigSchemaIsCurrent(t *testing.T) {
	want, err := JSONSchemaBytes()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("..", "doc", "config.schema.json")
	if updateDocs() {
		if err := os.WriteFile(path, want, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("%s is stale: run UPDATE_CONFIG_DOCS=1 go test ./config -run TestGeneratedConfig (read error: %v)", path, err)
	}
}

func TestGeneratedConfigReferenceIsCurrent(t *testing.T) {
	for lang, path := range map[string]string{
		"en-US": filepath.Join("..", "bandoc", "en-US", "guide", "configuration.md"),
		"zh-CN": filepath.Join("..", "bandoc", "zh-CN", "guide", "configuration.md"),
	} {
		doc, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		next, ok := SpliceReference(string(doc), ReferenceMarkdown(lang))
		if !ok {
			t.Fatalf("%s has no config-reference markers", path)
		}
		if next == string(doc) {
			continue
		}
		if updateDocs() {
			if err := os.WriteFile(path, []byte(next), 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		t.Fatalf("%s: generated key reference is stale: run UPDATE_CONFIG_DOCS=1 go test ./config -run TestGeneratedConfig", path)
	}
}

// Every key of the shipped reference configuration satisfies the generated JSON Schema, and the schema
// rejects an unknown key and a bad enum.
func TestJSONSchemaAcceptsReferenceConfig(t *testing.T) {
	schema := JSONSchema()
	resolved, err := schema.Resolve(nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join("..", "doc", "config.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var instance map[string]any
	if err := yaml.Unmarshal([]byte(os.ExpandEnv(string(raw))), &instance); err != nil {
		t.Fatal(err)
	}
	instance = toJSONValue(instance).(map[string]any)
	if err := resolved.Validate(instance); err != nil {
		t.Fatalf("doc/config.yml violates the generated schema: %v", err)
	}
	for name, bad := range map[string]string{
		"unknown root key": `{"unknown_key": 1}`,
		"bad env":          `{"env": "live"}`,
		"unknown nested":   `{"database": {"urll": "x"}}`,
		"bad advanced":     `{"data": {"page_rows": 0}}`,
		"bad engine":       `{"run_policy": [{"name": "x", "engine": "gpu"}]}`,
	} {
		var value any
		if err := json.Unmarshal([]byte(bad), &value); err != nil {
			t.Fatal(err)
		}
		if resolved.Validate(value) == nil {
			t.Errorf("schema accepted %s", name)
		}
	}
	if err := resolved.Validate(map[string]any{"x-anchors": map[string]any{"a": 1}}); err != nil {
		t.Errorf("schema rejected an extension key: %v", err)
	}
}

// toJSONValue converts yaml.v3 output (map[string]any, ints) to values a JSON Schema validator accepts.
func toJSONValue(value any) any {
	switch item := value.(type) {
	case map[string]any:
		for key, child := range item {
			item[key] = toJSONValue(child)
		}
		return item
	case []any:
		for i, child := range item {
			item[i] = toJSONValue(child)
		}
		return item
	case int:
		return float64(item)
	case int64:
		return float64(item)
	case uint64:
		return float64(item)
	case string:
		return strings.Clone(item)
	}
	return value
}
