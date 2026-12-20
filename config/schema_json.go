package config

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/google/jsonschema-go/jsonschema"
)

// JSONSchema describes the YAML configuration of a run. It is derived from the struct tags (yaml, schema, doc)
// of Config and its nested structs and from the advanced section tables (advanced.go): there is no second
// declaration to maintain. The Web configuration editor and the MCP configuration tools serve it.
func JSONSchema() *jsonschema.Schema {
	b := &schemaBuilder{}
	root := b.structSchema(reflect.TypeFor[Config](), "")
	root.Schema = "https://json-schema.org/draft/2020-12/schema"
	root.Title = "Banbot configuration"
	root.Description = "YAML configuration of a Banbot run. Unknown keys are rejected; root keys prefixed `x-` are ignored (YAML anchors). " +
		"Use backtest_preflight for merge rules and semantic validation."
	root.Properties["config_version"] = &jsonschema.Schema{Type: "integer", Enum: []any{1, 2}, Description: "Optional and ignored."}
	root.PatternProperties = map[string]*jsonschema.Schema{"^" + regexpQuote(ExtensionPrefix): {Description: "Extension key: anchors and notes."}}
	return root
}

// JSONSchemaBytes is JSONSchema rendered as indented JSON with a trailing newline (the generated doc/config.schema.json).
func JSONSchemaBytes() ([]byte, error) {
	raw, err := json.MarshalIndent(JSONSchema(), "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

func regexpQuote(text string) string { return strings.NewReplacer("-", `\-`).Replace(text) }

type schemaBuilder struct {
	docs map[string]advDoc // advancedDocs, loaded on first use
}

// advancedDoc is the English reference text of an advanced key ("" when undocumented).
func (b *schemaBuilder) advancedDoc(section, key string) string {
	if b.docs == nil {
		b.docs = advancedDocs()
	}
	return b.docs[section+"."+key].En
}

// describe puts the reference text of an advanced key before the type note its rule already gave.
func describe(prop *jsonschema.Schema, text string) {
	if text == "" {
		return
	}
	if prop.Description != "" {
		text += " " + prop.Description
	}
	prop.Description = text
}

func (b *schemaBuilder) structSchema(t reflect.Type, path string) *jsonschema.Schema {
	info := infoOf(t)
	res := &jsonschema.Schema{Types: []string{"object", "null"}, Properties: make(map[string]*jsonschema.Schema, len(info.Fields))}
	for _, f := range info.Fields {
		child := f.Key
		if path != "" {
			child = path + "." + f.Key
		}
		prop := b.fieldSchema(f, child)
		res.Properties[f.Key] = prop
		if f.Required {
			res.Required = append(res.Required, f.Key)
		}
	}
	if t == reflect.TypeFor[RunPolicyConfig]() {
		// the factor engine keys sit flat beside the strategy fields
		for _, key := range factorPolicyKeys {
			if _, exists := res.Properties[key]; !exists {
				prop := b.advancedSchema("run_policy[0]."+key, advancedRules()[key])
				describe(prop, b.advancedDoc("factor", key))
				res.Properties[key] = prop
			}
		}
	}
	if !info.Open {
		res.AdditionalProperties = &jsonschema.Schema{Not: &jsonschema.Schema{}}
	}
	return res
}

func (b *schemaBuilder) fieldSchema(f fieldInfo, path string) *jsonschema.Schema {
	var res *jsonschema.Schema
	switch path {
	case "data", "execution":
		res = b.advancedSchema(path, advRule{Kind: advMap})
	default:
		res = b.typeSchema(f.Type, path)
	}
	if f.Doc != "" {
		res.Description = f.Doc
	}
	if len(f.Enum) > 0 {
		values := make([]any, len(f.Enum))
		for i, item := range f.Enum {
			values[i] = item
		}
		res.Enum = values
	}
	if f.Min != nil {
		res.Minimum = f.Min
	}
	if f.Max != nil {
		res.Maximum = f.Max
	}
	if f.Default != "" {
		raw := f.Default
		if f.Type.Kind() == reflect.String {
			raw = fmt.Sprintf("%q", f.Default)
		}
		res.Default = json.RawMessage(raw)
	}
	return res
}

func (b *schemaBuilder) typeSchema(t reflect.Type, path string) *jsonschema.Schema {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Struct:
		return b.structSchema(t, path)
	case reflect.Map:
		elem := t.Elem()
		for elem.Kind() == reflect.Pointer {
			elem = elem.Elem()
		}
		res := &jsonschema.Schema{Types: []string{"object", "null"}}
		switch elem.Kind() {
		case reflect.Struct, reflect.Map, reflect.Slice:
			res.AdditionalProperties = b.typeSchema(elem, path+".<name>")
		case reflect.Interface:
		default:
			res.AdditionalProperties = b.typeSchema(elem, path+".<name>")
		}
		return res
	case reflect.Slice, reflect.Array:
		return &jsonschema.Schema{Types: []string{"array", "null"}, Items: b.typeSchema(t.Elem(), path+"[]")}
	case reflect.String:
		return nullable("string")
	case reflect.Bool:
		return nullable("boolean")
	case reflect.Float32, reflect.Float64:
		return nullable("number")
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return nullable("integer")
	}
	return &jsonschema.Schema{} // interface: any YAML value
}

// advancedSchema renders the section matched by path (an open object when no section matches) with the
// value rule of the key that holds it.
func (b *schemaBuilder) advancedSchema(path string, rule advRule) *jsonschema.Schema {
	key := path[strings.LastIndexAny(path, ".")+1:]
	if section, ok := advancedSectionOf(path); ok && rule.Kind == advMap && len(path) < 160 {
		rules := advancedRules()
		res := &jsonschema.Schema{Type: "object", Properties: make(map[string]*jsonschema.Schema, len(section.Keys)),
			AdditionalProperties: &jsonschema.Schema{Not: &jsonschema.Schema{}}}
		for _, name := range section.Keys {
			child := rules[name]
			switch name {
			case "mode":
				child = advRule{Kind: advEnum, Enum: section.Modes}
			case "method":
				child = advRule{Kind: advEnum, Enum: section.Methods}
			case "group":
				if section.Name == "research" {
					child = advRule{Kind: advMap}
				}
			}
			childPath := path + "." + name
			switch {
			case name == "accounts" || name == "by_asset":
				prop := &jsonschema.Schema{Type: "object"}
				prop.AdditionalProperties = b.advancedSchema(childPath+".<name>", advRule{Kind: advMap})
				res.Properties[name] = prop
			case name == "instruments" && (section.Name == "execution" || section.Name == "account"):
				prop := &jsonschema.Schema{Type: "object", PropertyNames: &jsonschema.Schema{Pattern: "^[1-9][0-9]*$"}}
				prop.AdditionalProperties = b.advancedSchema(childPath+".<sid>", advRule{Kind: advMap})
				res.Properties[name] = prop
			case name == "chunks" || name == "labels":
				res.Properties[name] = &jsonschema.Schema{Type: "array", Items: b.advancedSchema(childPath+"[0]", advRule{Kind: advMap})}
			default:
				res.Properties[name] = b.advancedSchema(childPath, child)
			}
			describe(res.Properties[name], b.advancedDoc(section.Name, name))
		}
		return res
	}
	res := &jsonschema.Schema{}
	switch rule.Kind {
	case advString:
		res.Type, res.MinLength = "string", intPtr(1)
	case advEnum:
		res.Type = "string"
		for _, item := range rule.Enum {
			res.Enum = append(res.Enum, item)
		}
	case advPosInt:
		res.Type, res.Minimum = "integer", f64(1)
	case advNonNeg:
		res.Type, res.Minimum = "integer", f64(0)
	case advIntRange:
		res.Type, res.Minimum, res.Maximum = "integer", rule.Lo, rule.Hi
	case advNumber:
		res.Type = "number"
		if rule.Lo != nil {
			if rule.LoOpen {
				res.ExclusiveMinimum = rule.Lo
			} else {
				res.Minimum = rule.Lo
			}
		}
		if rule.Hi != nil {
			if rule.HiOpen {
				res.ExclusiveMaximum = rule.Hi
			} else {
				res.Maximum = rule.Hi
			}
		}
	case advDecimal:
		res.Types = []string{"string", "number"}
		res.Description = "Nonnegative decimal; a string keeps full precision."
	case advBool:
		res.Type = "boolean"
	case advList:
		res.Type = "array"
	case advStrList:
		res.Type, res.Items = "array", &jsonschema.Schema{Type: "string", MinLength: intPtr(1)}
	case advPosInts:
		res.Type, res.Items = "array", &jsonschema.Schema{Type: "integer", Minimum: f64(1)}
	case advMap:
		res.Type = "object"
	case advDuration:
		res.Type, res.Description = "string", "Go duration such as 4h or 90m."
	case advRemoved:
		res.Not = &jsonschema.Schema{}
		res.Description = "Removed key."
	}
	_ = key
	return res
}

func intPtr(v int) *int { return &v }

// nullable is a scalar type that also accepts YAML null (`key:` with no value), which the loader reads as unset.
func nullable(kind string) *jsonschema.Schema {
	return &jsonschema.Schema{Types: []string{kind, "null"}}
}
