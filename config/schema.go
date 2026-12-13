package config

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// The configuration structs are the single declaration of a key. Besides the yaml (and mapstructure) tag a field
// may carry
//
//	schema:"required enum=a|b min=0 max=10 default=5 init"   validation and defaults, space separated
//	doc:"one line of reference documentation"
//
// Known keys, unknown-key errors, defaults, enum/range/required validation, the JSON Schema and the reference
// tables of doc/ and bandoc are all derived from these tags (see schema_json.go and schema_doc.go).
//
// required  the key must be set (non-zero) wherever its struct is present
// enum=...  the value must be one of the |-separated choices (empty stays valid unless required)
// min/max   inclusive numeric bounds on a set value
// default=  value applied when the field is zero (recorded as a "default" origin)
// hint      the enum is documentation only (the normalizer of the key enforces it and accepts spelling variants)
// init      a nil struct pointer is allocated when a Runtime normalizes the configuration, so defaults inside
//           it apply (a loaded Spec keeps it nil)

// fieldInfo is the parsed declaration of one yaml key.
type fieldInfo struct {
	Key      string
	Name     string // Go field name
	Type     reflect.Type
	Index    []int
	Doc      string
	Required bool
	Init     bool
	Enum     []string
	Min, Max *float64
	Default  string
	Hint     bool // enum is documentation only: a normalizer that accepts spelling variants enforces it
}

// structInfo lists the keys of a struct type. Open is set when an inline map (`inline` / `,remain`) accepts
// any other key.
type structInfo struct {
	Fields []fieldInfo
	Open   bool
	byKey  map[string]*fieldInfo
}

// infoOf parses the tags of a struct type. Configuration is loaded once per process start, so nothing is cached.
func infoOf(t reflect.Type) *structInfo {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	info := &structInfo{byKey: make(map[string]*fieldInfo)}
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		key, options, _ := strings.Cut(f.Tag.Get("yaml"), ",")
		if key == "-" {
			continue
		}
		if strings.Contains(options, "inline") {
			info.Open = true
			continue
		}
		if key == "" {
			key = strings.ToLower(f.Name)
		}
		fi := fieldInfo{Key: key, Name: f.Name, Type: f.Type, Index: f.Index, Doc: f.Tag.Get("doc")}
		for _, token := range strings.Fields(f.Tag.Get("schema")) {
			name, value, _ := strings.Cut(token, "=")
			switch name {
			case "required":
				fi.Required = true
			case "init":
				fi.Init = true
			case "hint":
				fi.Hint = true
			case "enum":
				fi.Enum = strings.Split(value, "|")
			case "min", "max":
				number, err := strconv.ParseFloat(value, 64)
				if err != nil {
					panic(fmt.Sprintf("config schema: %s.%s: bad %s %q", t.Name(), f.Name, name, value))
				}
				if name == "min" {
					fi.Min = &number
				} else {
					fi.Max = &number
				}
			case "default":
				fi.Default = value
			default:
				panic(fmt.Sprintf("config schema: %s.%s: unknown schema token %q", t.Name(), f.Name, token))
			}
		}
		info.Fields = append(info.Fields, fi)
	}
	for i := range info.Fields {
		info.byKey[info.Fields[i].Key] = &info.Fields[i]
	}
	return info
}

// ExtensionPrefix marks root keys the loader ignores: they only carry YAML anchors (`x-common: &common {...}`)
// and notes. Every other key no struct declares is an error.
const ExtensionPrefix = "x-"

// KnownKeys lists the yaml keys of a struct type in declaration order.
func KnownKeys(sample any) []string {
	t := reflect.TypeOf(sample)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	info := infoOf(t)
	keys := make([]string, len(info.Fields))
	for i, f := range info.Fields {
		keys[i] = f.Key
	}
	return keys
}

// elemOf unwraps pointers, slices and maps to the struct type behind a field type, if any.
func structElem(t reflect.Type) (reflect.Type, bool) {
	for {
		switch t.Kind() {
		case reflect.Pointer, reflect.Slice, reflect.Array:
			t = t.Elem()
		case reflect.Map:
			t = t.Elem()
		case reflect.Struct:
			return t, true
		default:
			return nil, false
		}
	}
}

// checkKnownKeys walks a parsed YAML tree against the struct type and reports the first key that no struct
// declares. Structs with an inline map (policy `More`, pair filters) stay open.
func checkKnownKeys(t reflect.Type, value any, path string, where func(string) string) error {
	var found []string
	collectUnknownKeys(t, value, path, where, &found)
	if len(found) == 0 {
		return nil
	}
	return fmt.Errorf("%s", strings.Join(found, "; "))
}

// collectUnknownKeys appends one message per key no struct declares (all of them, in key order).
func collectUnknownKeys(t reflect.Type, value any, path string, where func(string) string, out *[]string) {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Struct:
		fields, ok := value.(map[string]any)
		if !ok {
			return // a type mismatch is the decoder's to report
		}
		info := infoOf(t)
		for _, key := range slices.Sorted(mapKeys(fields)) {
			field, known := info.byKey[key]
			if !known {
				if info.Open {
					continue
				}
				*out = append(*out, unknownKeyError(path, key, info, where).Error())
				continue
			}
			child := key
			if path != "" {
				child = path + "." + key
			}
			collectUnknownKeys(field.Type, fields[key], child, where, out)
		}
	case reflect.Slice, reflect.Array:
		items, ok := value.([]any)
		if !ok {
			return
		}
		for i, item := range items {
			collectUnknownKeys(t.Elem(), item, fmt.Sprintf("%s[%d]", path, i), where, out)
		}
	case reflect.Map:
		if _, isStruct := structElem(t.Elem()); !isStruct {
			return
		}
		fields, ok := value.(map[string]any)
		if !ok {
			return
		}
		for _, key := range slices.Sorted(mapKeys(fields)) {
			collectUnknownKeys(t.Elem(), fields[key], path+"."+key, where, out)
		}
	}
}

func mapKeys(m map[string]any) func(func(string) bool) {
	return func(yield func(string) bool) {
		for key := range m {
			if !yield(key) {
				return
			}
		}
	}
}

func unknownKeyError(path, key string, info *structInfo, where func(string) string) error {
	full := key
	if path != "" {
		full = path + "." + key
	}
	known := make([]string, len(info.Fields))
	for i, f := range info.Fields {
		known[i] = f.Key
	}
	msg := fmt.Sprintf("%s is not a configuration key", full)
	if hint := closestKey(key, known); hint != "" {
		msg += fmt.Sprintf(" (did you mean %q?)", hint)
	} else if len(known) <= 24 {
		msg += fmt.Sprintf(" (known: %s)", strings.Join(known, ", "))
	}
	if where != nil {
		if source := where(full); source != "" {
			msg = source + ": " + msg
		}
	}
	return fmt.Errorf("%s", msg)
}

// closestKey suggests the known key within edit distance 2 (and under a third of the length) of key.
func closestKey(key string, known []string) string {
	best, bestDist := "", 3
	for _, candidate := range known {
		if d := editDistance(key, candidate); d < bestDist && d <= len(candidate)/3+1 {
			best, bestDist = candidate, d
		}
	}
	return best
}

func editDistance(a, b string) int {
	prev := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur := make([]int, len(b)+1)
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev = cur
	}
	return prev[len(b)]
}

// applyDefaults fills the zero fields of the struct behind root that declare a default, allocating `init`
// pointers on the way. record receives the yaml path of every default applied.
func applyDefaults(root any, withInit bool, record func(path string)) error {
	return walkDefaults(reflect.ValueOf(root), "", withInit, record)
}

func walkDefaults(v reflect.Value, path string, withInit bool, record func(string)) error {
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Struct:
		info := infoOf(v.Type())
		for _, f := range info.Fields {
			field := v.FieldByIndex(f.Index)
			child := f.Key
			if path != "" {
				child = path + "." + f.Key
			}
			if withInit && f.Init && field.Kind() == reflect.Pointer && field.IsNil() {
				field.Set(reflect.New(field.Type().Elem()))
			}
			if f.Default != "" && field.IsZero() {
				if err := setDefault(field, f.Default); err != nil {
					return fmt.Errorf("%s: bad default: %w", child, err)
				}
				if record != nil {
					record(child)
				}
				continue
			}
			if err := walkDefaults(field, child, withInit, record); err != nil {
				return err
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if err := walkDefaults(v.Index(i), fmt.Sprintf("%s[%d]", path, i), withInit, record); err != nil {
				return err
			}
		}
	case reflect.Map:
		iter := v.MapRange()
		for iter.Next() {
			if iter.Value().Kind() == reflect.Pointer {
				if err := walkDefaults(iter.Value(), path+"."+fmt.Sprint(iter.Key()), withInit, record); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func setDefault(field reflect.Value, text string) error {
	switch field.Kind() {
	case reflect.String:
		field.SetString(text)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return err
		}
		field.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			return err
		}
		field.SetUint(n)
	case reflect.Float32, reflect.Float64:
		n, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return err
		}
		field.SetFloat(n)
	case reflect.Bool:
		b, err := strconv.ParseBool(text)
		if err != nil {
			return err
		}
		field.SetBool(b)
	default:
		return fmt.Errorf("unsupported default for %s", field.Kind())
	}
	return nil
}

// validateSchema checks the enum, range and required declarations of the struct behind root. Zero values pass
// enum and range checks (an unset key keeps its default); required fails on zero.
func validateSchema(root any) error {
	return walkValidate(reflect.ValueOf(root), "")
}

func walkValidate(v reflect.Value, path string) error {
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Struct:
		info := infoOf(v.Type())
		for _, f := range info.Fields {
			field := v.FieldByIndex(f.Index)
			child := f.Key
			if path != "" {
				child = path + "." + f.Key
			}
			if f.Required && field.IsZero() {
				return fmt.Errorf("%s is required", child)
			}
			if !field.IsZero() {
				if err := checkScalar(field, f, child); err != nil {
					return err
				}
			}
			if err := walkValidate(field, child); err != nil {
				return err
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if err := walkValidate(v.Index(i), fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	case reflect.Map:
		keys := v.MapKeys()
		sort.Slice(keys, func(i, j int) bool { return fmt.Sprint(keys[i]) < fmt.Sprint(keys[j]) })
		for _, key := range keys {
			if err := walkValidate(v.MapIndex(key), path+"."+fmt.Sprint(key)); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkScalar(field reflect.Value, f fieldInfo, path string) error {
	for field.Kind() == reflect.Pointer {
		field = field.Elem()
	}
	var number float64
	switch field.Kind() {
	case reflect.String:
		if len(f.Enum) > 0 && !f.Hint && !slices.Contains(f.Enum, field.String()) {
			return fmt.Errorf("%s must be one of %s, got %q", path, strings.Join(f.Enum, ", "), field.String())
		}
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		number = float64(field.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		number = float64(field.Uint())
	case reflect.Float32, reflect.Float64:
		number = field.Float()
		if math.IsNaN(number) {
			return fmt.Errorf("%s must not be NaN", path)
		}
	default:
		return nil
	}
	if f.Min != nil && number < *f.Min {
		return fmt.Errorf("%s must be >= %v, got %v", path, *f.Min, number)
	}
	if f.Max != nil && number > *f.Max {
		return fmt.Errorf("%s must be <= %v, got %v", path, *f.Max, number)
	}
	return nil
}

// FieldDecl is the declaration of one configuration key as the struct tags state it.
type FieldDecl struct {
	Key      string
	Kind     string // string, bool, number, integer, list, map
	Enum     []string
	Min, Max *float64
	Default  string
	Doc      string
	Required bool
}

// LookupField resolves a dotted configuration path (`database.max_pool_size`, `markets.<label>.type`,
// `accounts.<name>.prod.api_key`) to its declaration. Map entries and list items use any placeholder segment.
func LookupField(path string) (FieldDecl, bool) {
	t := reflect.TypeFor[Config]()
	var f fieldInfo
	found := false
	for _, segment := range strings.Split(path, ".") {
		if found {
			// descend through pointers, maps and slices to the next struct
			for {
				for t.Kind() == reflect.Pointer {
					t = t.Elem()
				}
				if t.Kind() == reflect.Map || t.Kind() == reflect.Slice || t.Kind() == reflect.Array {
					t = t.Elem()
					continue
				}
				break
			}
			if t.Kind() != reflect.Struct {
				return FieldDecl{}, false
			}
		}
		segment = strings.TrimSuffix(segment, "[]")
		info := infoOf(t)
		next, ok := info.byKey[segment]
		if !ok {
			if found && (strings.HasPrefix(segment, "<") || segment == "*") {
				continue // map key placeholder: stay on the same type
			}
			return FieldDecl{}, false
		}
		f, found = *next, true
		t = f.Type
	}
	if !found {
		return FieldDecl{}, false
	}
	return FieldDecl{Key: f.Key, Kind: typeName(f.Type), Enum: f.Enum, Min: f.Min, Max: f.Max, Default: f.Default, Doc: f.Doc, Required: f.Required}, true
}
