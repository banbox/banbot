package cmdkit

import (
	"encoding"
	"encoding/json"
	"reflect"
	"strings"
)

// NonNullTag is the struct tag that keeps a nil slice or map as JSON null: a field whose contract says "null when
// absent" (a front-end form without operator metadata, a vendor calendar without a schedule) is tagged
// `nullable:"true"`. Every other slice or map field of a JSON query payload is a list or an object that is always
// present: an empty one encodes as [] or {}, never null.
const NonNullTag = "nullable"

var (
	jsonMarshalerType = reflect.TypeFor[json.Marshaler]()
	textMarshalerType = reflect.TypeFor[encoding.TextMarshaler]()
)

// NormalizeEmptyCollections returns data with every nil slice or map field of its structs replaced by an empty one,
// so the JSON of a list or object field is [] or {} and never null (the CLI JSON contract: collections are always
// present). A field with omitempty/omitzero/`json:"-"`, a `nullable:"true"` field, raw bytes (json.RawMessage) and nil
// values inside a map[string]any (a NULL is data) are left as they are; types with their own JSON encoding are
// not entered. The value is copied where it changes, never mutated.
func NormalizeEmptyCollections(data any) any {
	if data == nil {
		return nil
	}
	out, changed := fixCollections(reflect.ValueOf(data))
	if !changed {
		return data
	}
	return out.Interface()
}

func ownEncoding(t reflect.Type) bool {
	return t.Implements(jsonMarshalerType) || t.Implements(textMarshalerType) ||
		reflect.PointerTo(t).Implements(jsonMarshalerType) || reflect.PointerTo(t).Implements(textMarshalerType)
}

// holdsCollections reports whether a value of type t can contain a struct field to fix.
func holdsCollections(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Struct, reflect.Pointer, reflect.Interface, reflect.Slice, reflect.Map:
		return true
	}
	return false
}

func fixCollections(v reflect.Value) (reflect.Value, bool) {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() || ownEncoding(v.Type()) {
			return v, false
		}
		elem, changed := fixCollections(v.Elem())
		if !changed {
			return v, false
		}
		ptr := reflect.New(v.Type().Elem())
		ptr.Elem().Set(elem)
		return ptr, true
	case reflect.Interface:
		if v.IsNil() {
			return v, false
		}
		elem, changed := fixCollections(v.Elem())
		if !changed {
			return v, false
		}
		boxed := reflect.New(v.Type()).Elem()
		boxed.Set(elem)
		return boxed, true
	case reflect.Struct:
		if ownEncoding(v.Type()) {
			return v, false
		}
		return fixStruct(v)
	case reflect.Slice:
		if v.IsNil() || !holdsCollections(v.Type().Elem()) || ownEncoding(v.Type()) {
			return v, false
		}
		var out reflect.Value
		for i := 0; i < v.Len(); i++ {
			if elem, changed := fixCollections(v.Index(i)); changed {
				if !out.IsValid() {
					out = reflect.MakeSlice(v.Type(), v.Len(), v.Len())
					reflect.Copy(out, v)
				}
				out.Index(i).Set(elem)
			}
		}
		if !out.IsValid() {
			return v, false
		}
		return out, true
	case reflect.Map:
		if v.IsNil() || !holdsCollections(v.Type().Elem()) || ownEncoding(v.Type()) {
			return v, false
		}
		var out reflect.Value
		iter := v.MapRange()
		for iter.Next() {
			if elem, changed := fixCollections(iter.Value()); changed {
				if !out.IsValid() {
					out = reflect.MakeMapWithSize(v.Type(), v.Len())
					for it := v.MapRange(); it.Next(); {
						out.SetMapIndex(it.Key(), it.Value())
					}
				}
				out.SetMapIndex(iter.Key(), elem)
			}
		}
		if !out.IsValid() {
			return v, false
		}
		return out, true
	}
	return v, false
}

func fixStruct(v reflect.Value) (reflect.Value, bool) {
	var out reflect.Value
	set := func(i int, field reflect.Value) {
		if !out.IsValid() {
			out = reflect.New(v.Type()).Elem()
			out.Set(v)
		}
		out.Field(i).Set(field)
	}
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if !sf.IsExported() {
			continue
		}
		tag := sf.Tag.Get("json")
		if tag == "-" {
			continue
		}
		field := v.Field(i)
		if (field.Kind() == reflect.Slice || field.Kind() == reflect.Map) && field.IsNil() {
			opts := strings.Split(tag, ",")[1:]
			if sf.Tag.Get(NonNullTag) == "true" || sf.Type.Elem().Kind() == reflect.Uint8 && field.Kind() == reflect.Slice ||
				ownEncoding(sf.Type) {
				continue
			}
			skip := false
			for _, opt := range opts {
				skip = skip || opt == "omitempty" || opt == "omitzero"
			}
			if skip {
				continue
			}
			if field.Kind() == reflect.Slice {
				set(i, reflect.MakeSlice(sf.Type, 0, 0))
			} else {
				set(i, reflect.MakeMap(sf.Type))
			}
			continue
		}
		if fixed, changed := fixCollections(field); changed {
			set(i, fixed)
		}
	}
	if !out.IsValid() {
		return v, false
	}
	return out, true
}
