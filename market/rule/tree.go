package rule

import (
	"fmt"
	"math"
	"reflect"
	"strings"
)

// Rule bodies are exchanged as trees (see Tree) and mapped onto the declaration structs with this small
// reflective codec, so the structs need no JSON or YAML tags and their own JSON encoding (which feeds rule
// versions and the API) is not tied to the rule file format. A field is part of the format when it carries a
// `rule:"name[,omitempty]"` tag.

// encodeTree turns a declaration value into a tree.
func encodeTree(v reflect.Value) any {
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return nil
		}
		return encodeTree(v.Elem())
	case reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		return encodeTree(v.Elem())
	case reflect.Struct:
		m := make(map[string]any, v.NumField())
		t := v.Type()
		for i := 0; i < t.NumField(); i++ {
			name, omit, ok := fieldName(t.Field(i))
			if !ok || (omit && isEmpty(v.Field(i))) {
				continue
			}
			m[name] = encodeTree(v.Field(i))
		}
		return m
	case reflect.Slice:
		s := make([]any, v.Len())
		for i := range s {
			s[i] = encodeTree(v.Index(i))
		}
		return s
	case reflect.Map:
		m := make(map[string]any, v.Len())
		for it := v.MapRange(); it.Next(); {
			m[it.Key().String()] = encodeTree(it.Value())
		}
		return m
	}
	return v.Interface()
}

func isEmpty(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Slice, reflect.Map:
		return v.Len() == 0
	case reflect.Pointer, reflect.Interface:
		return v.IsNil()
	}
	return v.IsZero()
}

// fieldName reads the rule tag of a struct field.
func fieldName(f reflect.StructField) (name string, omitEmpty, ok bool) {
	tag, found := f.Tag.Lookup("rule")
	if !found || !f.IsExported() {
		return "", false, false
	}
	name, opts, _ := strings.Cut(tag, ",")
	return name, opts == "omitempty", name != "" && name != "-"
}

// decodeTree strictly maps a tree onto v: a key that names no field is an error, and so is a value of the wrong
// kind. A nil tree leaves v as it is.
func decodeTree(t any, v reflect.Value, path string) error {
	if t == nil {
		return nil
	}
	switch v.Kind() {
	case reflect.Pointer:
		p := reflect.New(v.Type().Elem())
		if err := decodeTree(t, p.Elem(), path); err != nil {
			return err
		}
		v.Set(p)
		return nil
	case reflect.Struct:
		m, ok := t.(map[string]any)
		if !ok {
			return mismatch(path, t, v)
		}
		fields := map[string]int{}
		for i := 0; i < v.NumField(); i++ {
			if name, _, ok := fieldName(v.Type().Field(i)); ok {
				fields[name] = i
			}
		}
		for key, val := range m {
			i, ok := fields[key]
			if !ok {
				return fmt.Errorf("%s: unknown field %q", pathOrRoot(path), key)
			}
			if err := decodeTree(val, v.Field(i), join(path, key)); err != nil {
				return err
			}
		}
		return nil
	case reflect.Slice:
		s, ok := t.([]any)
		if !ok {
			return mismatch(path, t, v)
		}
		out := reflect.MakeSlice(v.Type(), len(s), len(s))
		for i, e := range s {
			if err := decodeTree(e, out.Index(i), fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
		v.Set(out)
		return nil
	case reflect.Map:
		m, ok := t.(map[string]any)
		if !ok || v.Type().Key().Kind() != reflect.String {
			return mismatch(path, t, v)
		}
		out := reflect.MakeMapWithSize(v.Type(), len(m))
		for key, val := range m {
			e := reflect.New(v.Type().Elem()).Elem()
			if err := decodeTree(val, e, join(path, key)); err != nil {
				return err
			}
			out.SetMapIndex(reflect.ValueOf(key).Convert(v.Type().Key()), e)
		}
		v.Set(out)
		return nil
	case reflect.Float64:
		if f, ok := number(t); ok {
			v.SetFloat(f)
			return nil
		}
	case reflect.Int:
		if f, ok := number(t); ok && f == math.Trunc(f) && math.Abs(f) < 1<<53 {
			v.SetInt(int64(f))
			return nil
		}
	case reflect.Bool:
		if b, ok := t.(bool); ok {
			v.SetBool(b)
			return nil
		}
	case reflect.String:
		switch x := t.(type) {
		case string:
			v.SetString(x)
			return nil
		case bool, int, int64, uint64, float64: // a scalar written without quotes is its own text
			v.SetString(fmt.Sprint(x))
			return nil
		}
	}
	return mismatch(path, t, v)
}

func number(t any) (float64, bool) {
	switch x := t.(type) {
	case float64:
		return x, true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case uint64:
		return float64(x), true
	}
	return 0, false
}

func join(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

func pathOrRoot(path string) string {
	if path == "" {
		return "rule body"
	}
	return path
}

func mismatch(path string, t any, v reflect.Value) error {
	return fmt.Errorf("%s: cannot use %T as %s", pathOrRoot(path), t, v.Type())
}
