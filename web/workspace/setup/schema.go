package setup

import (
	"reflect"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/google/jsonschema-go/jsonschema"
)

// ConfigSchema describes the YAML fields of a Banbot run from the current configuration types.
func ConfigSchema() *jsonschema.Schema {
	root := yamlShape(reflect.TypeFor[config.Config](), map[reflect.Type]bool{})
	root.Schema = "https://json-schema.org/draft/2020-12/schema"
	root.Description = "YAML field types for a Banbot run. Use backtest_preflight for merge rules and semantic validation."
	root.Properties["config_version"] = &jsonschema.Schema{Type: "integer"}
	root.Properties["run_policy"] = &jsonschema.Schema{
		Type: "array", Items: yamlShape(reflect.TypeFor[config.RunPolicyConfig](), map[reflect.Type]bool{}),
	}
	for _, key := range []string{"data", "execution", "account_execution"} {
		root.Properties[key] = &jsonschema.Schema{Type: "object"}
	}
	return root
}

func yamlShape(t reflect.Type, active map[reflect.Type]bool) *jsonschema.Schema {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if active[t] {
		return &jsonschema.Schema{}
	}
	active[t] = true
	defer delete(active, t)
	switch t.Kind() {
	case reflect.Struct:
		fields := map[string]*jsonschema.Schema{}
		for _, f := range reflect.VisibleFields(t) {
			if !f.IsExported() || len(f.Index) != 1 {
				continue
			}
			key, options, _ := strings.Cut(f.Tag.Get("yaml"), ",")
			if key == "-" {
				continue
			}
			shape := yamlShape(f.Type, active)
			if strings.Contains(options, "inline") {
				for name, property := range shape.Properties {
					fields[name] = property
				}
				continue
			}
			if key == "" {
				key = strings.ToLower(f.Name)
			}
			fields[key] = shape
		}
		return &jsonschema.Schema{Type: "object", Properties: fields}
	case reflect.Map:
		return &jsonschema.Schema{Type: "object", AdditionalProperties: yamlShape(t.Elem(), active)}
	case reflect.Slice, reflect.Array:
		return &jsonschema.Schema{Type: "array", Items: yamlShape(t.Elem(), active)}
	case reflect.String:
		return &jsonschema.Schema{Type: "string"}
	case reflect.Bool:
		return &jsonschema.Schema{Type: "boolean"}
	case reflect.Float32, reflect.Float64:
		return &jsonschema.Schema{Type: "number"}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return &jsonschema.Schema{Type: "integer"}
	default:
		return &jsonschema.Schema{}
	}
}
