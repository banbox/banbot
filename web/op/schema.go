package op

import (
	"encoding/json"
	"reflect"
	"strconv"
	"strings"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/google/jsonschema-go/jsonschema"
)

// field is one wire field of an input struct (embedded structs are flattened).
type field struct {
	JSON, Query string
	Index       []int
	Type        reflect.Type
	Validate    string
}

func inputFields(t reflect.Type) []field {
	var out []field
	var walk func(t reflect.Type, prefix []int)
	walk = func(t reflect.Type, prefix []int) {
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			index := append(append([]int(nil), prefix...), i)
			if f.Anonymous && f.Type.Kind() == reflect.Struct && f.Tag.Get("json") == "" {
				walk(f.Type, index)
				continue
			}
			if !f.IsExported() {
				continue
			}
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			query, _, _ := strings.Cut(f.Tag.Get("query"), ",")
			if name == "-" {
				continue
			}
			if name == "" {
				name = f.Name
			}
			out = append(out, field{JSON: name, Query: query, Index: index, Type: f.Type, Validate: f.Tag.Get("validate")})
		}
	}
	if t.Kind() == reflect.Struct {
		walk(t, nil)
	}
	return out
}

// inputSchema reflects the JSON Schema of an input struct and mirrors the
// validate tags into it (required, bounds, enums), so the advertised schema
// states the rules the adapters enforce.
func inputSchema[In any](paging *Paging) (*jsonschema.Schema, []field) {
	schema, err := jsonschema.For[In](forOptions())
	if err != nil || schema.Type != "object" {
		panic("operation input must be a struct: " + reflect.TypeFor[In]().String())
	}
	fields := inputFields(reflect.TypeFor[In]())
	schema.AdditionalProperties = &jsonschema.Schema{Not: &jsonschema.Schema{}}
	schema.Required = nil
	for _, f := range fields {
		prop := schema.Properties[f.JSON]
		if prop == nil {
			continue
		}
		rules := map[string]string{}
		for _, rule := range strings.Split(f.Validate, ",") {
			name, param, _ := strings.Cut(rule, "=")
			rules[name] = param
		}
		if _, ok := rules["required"]; ok {
			schema.Required = append(schema.Required, f.JSON)
		}
		applyRules(prop, f.Type, rules)
		if paging != nil && f.JSON == "limit" {
			one := 1.0
			maxLimit := float64(paging.Max)
			prop.Minimum, prop.Maximum = &one, &maxLimit
			if paging.Default > 0 {
				prop.Default, _ = json.Marshal(paging.Default)
			}
		}
	}
	return schema, fields
}

func applyRules(prop *jsonschema.Schema, t reflect.Type, rules map[string]string) {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	num := func(text string) *float64 {
		v, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return nil
		}
		return &v
	}
	count := func(text string) *int {
		v, err := strconv.Atoi(text)
		if err != nil {
			return nil
		}
		return &v
	}
	for name, param := range rules {
		switch t.Kind() {
		case reflect.String:
			switch name {
			case "min":
				prop.MinLength = count(param)
			case "max":
				prop.MaxLength = count(param)
			case "oneof":
				for _, item := range strings.Fields(param) {
					prop.Enum = append(prop.Enum, item)
				}
			}
		case reflect.Slice, reflect.Array:
			switch name {
			case "min":
				prop.MinItems = count(param)
			case "max":
				prop.MaxItems = count(param)
			}
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64:
			switch name {
			case "min", "gte":
				prop.Minimum = num(param)
			case "max", "lte":
				prop.Maximum = num(param)
			case "gt":
				prop.ExclusiveMinimum = num(param)
			case "lt":
				prop.ExclusiveMaximum = num(param)
			}
		}
	}
}

// forOptions teaches the reflection the types that marshal to JSON differently from their Go shape:
// decimals travel as strings. Fields JSON Schema cannot describe are left unconstrained.
func forOptions() *jsonschema.ForOptions {
	return &jsonschema.ForOptions{IgnoreInvalidTypes: true, TypeSchemas: map[reflect.Type]*jsonschema.Schema{
		reflect.TypeFor[dnum.Dec](): {Type: "string", Description: "Decimal value encoded as a string."},
	}}
}

// outputSchema reflects the result type; a type JSON Schema cannot describe is
// documented as any value rather than failing registration.
func outputSchema[Out any]() *jsonschema.Schema {
	schema, err := jsonschema.For[Out](forOptions())
	if err != nil {
		return &jsonschema.Schema{}
	}
	return schema
}

// schemaMap converts a schema to its generic JSON form.
func schemaMap(s *jsonschema.Schema) map[string]any {
	raw, err := json.Marshal(s)
	if err != nil {
		return map[string]any{}
	}
	var out map[string]any
	if json.Unmarshal(raw, &out) != nil || out == nil {
		return map[string]any{}
	}
	return out
}
