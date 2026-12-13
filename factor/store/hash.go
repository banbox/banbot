package fstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// Raw values are cloned and hashed by concrete type, not converted through
// JSON. Unsupported cyclic/opaque values fail explicitly instead of losing a
// field. Persistence is optional gob export of bounded source chunks; computed
// state never retains the full raw archive.
func cloneValue(value reflect.Value) (reflect.Value, error) {
	if !value.IsValid() {
		return value, nil
	}
	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return reflect.Zero(value.Type()), nil
		}
		child, err := cloneValue(value.Elem())
		if err != nil {
			return reflect.Value{}, err
		}
		result := reflect.New(value.Type()).Elem()
		result.Set(child)
		return result, nil
	case reflect.Map:
		if value.IsNil() {
			return reflect.Zero(value.Type()), nil
		}
		result := reflect.MakeMapWithSize(value.Type(), value.Len())
		for _, key := range value.MapKeys() {
			copiedKey, err := cloneValue(key)
			if err != nil {
				return reflect.Value{}, err
			}
			child, err := cloneValue(value.MapIndex(key))
			if err != nil {
				return reflect.Value{}, err
			}
			result.SetMapIndex(copiedKey, child)
		}
		return result, nil
	case reflect.Slice:
		if value.IsNil() {
			return reflect.Zero(value.Type()), nil
		}
		result := reflect.MakeSlice(value.Type(), value.Len(), value.Len())
		for i := 0; i < value.Len(); i++ {
			child, err := cloneValue(value.Index(i))
			if err != nil {
				return reflect.Value{}, err
			}
			result.Index(i).Set(child)
		}
		return result, nil
	case reflect.Array:
		result := reflect.New(value.Type()).Elem()
		for i := 0; i < value.Len(); i++ {
			child, err := cloneValue(value.Index(i))
			if err != nil {
				return reflect.Value{}, err
			}
			result.Index(i).Set(child)
		}
		return result, nil
	case reflect.Pointer:
		if value.IsNil() {
			return reflect.Zero(value.Type()), nil
		}
		child, err := cloneValue(value.Elem())
		if err != nil {
			return reflect.Value{}, err
		}
		result := reflect.New(value.Type().Elem())
		result.Elem().Set(child)
		return result, nil
	case reflect.Struct:
		result := reflect.New(value.Type()).Elem()
		result.Set(value)
		for i := 0; i < value.NumField(); i++ {
			if !value.Type().Field(i).IsExported() && mutableReference(value.Field(i)) {
				return reflect.Value{}, fmt.Errorf("factor: raw type %s contains uncloneable private mutable state", value.Type())
			}
			if result.Field(i).CanSet() && value.Type().Field(i).IsExported() {
				child, err := cloneValue(value.Field(i))
				if err != nil {
					return reflect.Value{}, err
				}
				result.Field(i).Set(child)
			}
		}
		return result, nil
	case reflect.Chan, reflect.Func, reflect.UnsafePointer:
		return reflect.Value{}, fmt.Errorf("factor: unsupported raw type %s", value.Type())
	default:
		return value, nil
	}
}

func mutableReference(value reflect.Value) bool {
	switch value.Kind() {
	case reflect.Map, reflect.Slice, reflect.Pointer, reflect.Interface:
		return !value.IsNil()
	case reflect.Struct:
		for i := 0; i < value.NumField(); i++ {
			if mutableReference(value.Field(i)) {
				return true
			}
		}
	case reflect.Array:
		for i := 0; i < value.Len(); i++ {
			if mutableReference(value.Index(i)) {
				return true
			}
		}
	}
	return false
}

func CloneValues(values map[string]any) (map[string]any, error) {
	// Scalar-only rows (every K-line / extension field) need neither the
	// validation hash nor reflection: scalars are immutable values, so a map
	// copy is an exact deep clone (nil stays nil, NULL stays a nil interface).
	if copied, ok := cloneScalarValues(values); ok {
		return copied, nil
	}
	// Hash validates acyclic supported contents before recursive cloning.
	if _, err := ContentHash(values); err != nil {
		return nil, err
	}
	v, err := cloneValue(reflect.ValueOf(values))
	if err != nil {
		return nil, err
	}
	return v.Interface().(map[string]any), nil
}

// isScalarLeaf reports whether v is an immutable scalar of a basic kind whose
// canonical encoding is produced by canonicalScalar.
func isScalarLeaf(v any) bool {
	switch v.(type) {
	case nil, float64, float32, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, string, bool:
		return true
	}
	return false
}

func isScalarMap(values map[string]any) bool {
	for _, v := range values {
		if !isScalarLeaf(v) {
			return false
		}
	}
	return true
}

func cloneScalarValues(values map[string]any) (map[string]any, bool) {
	if values == nil {
		return nil, true
	}
	for _, v := range values {
		if !isScalarLeaf(v) {
			return nil, false
		}
	}
	out := make(map[string]any, len(values))
	for k, v := range values {
		out[k] = v
	}
	return out, true
}

var hashBufPool = sync.Pool{New: func() any { b := make([]byte, 0, 512); return &b }}

// ContentHash fingerprints concrete types and values, including missing versus
// NULL fields, using the same canonical encoding as immutable version stores.
func ContentHash(value any) (string, error) {
	bp := hashBufPool.Get().(*[]byte)
	defer hashBufPool.Put(bp)
	var active map[visit]bool
	b, err := appendCanonical((*bp)[:0], reflect.ValueOf(value), &active)
	*bp = b
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(b)
	var out [sha256.Size * 2]byte
	hex.Encode(out[:], digest[:])
	return string(out[:]), nil
}

type visit struct {
	kind    reflect.Kind
	address uintptr
}

// typeHeaders caches the "<pkgpath>:<type>;" prefix written before every value.
var typeHeaders sync.Map // reflect.Type -> string

// Digests (plan hash, snapshot identity, replay InputDigest, archives) fold the type header of every hashed
// value, so a type's header is part of the persisted identity. The factor tree was one package (factor) with
// factor/runner beside it; types moved into the split packages keep the header they had there.
func legacyPkgPath(path string) string {
	switch path {
	case modFactor + "/core", modFactor + "/store", modFactor + "/inputs", modFactor + "/panel", modFactor + "/portfolio":
		return modFactor
	case modFactor + "/input", modFactor + "/account", modFactor + "/strategies/statarb":
		return modFactor + "/runner"
	}
	return path
}

const modFactor = "github.com/banbox/banbot/factor"

// legacyQualifiers rewrites the package qualifier reflect prints inside a type string (also within composite
// types such as []fcore.Node) back to the former one. The split packages have unique names, so no other
// package's types are affected.
var legacyQualifiers = strings.NewReplacer(
	"fcore.", "factor.", "fstore.", "factor.", "finputs.", "factor.", "fpanel.", "factor.", "fportfolio.", "factor.",
	"finput.", "runner.", "faccount.", "runner.", "fstatarb.", "runner.",
)

func typeHeader(t reflect.Type) string {
	if h, ok := typeHeaders.Load(t); ok {
		return h.(string)
	}
	h := legacyPkgPath(t.PkgPath()) + ":" + legacyQualifiers.Replace(t.String()) + ";"
	typeHeaders.Store(t, h)
	return h
}

// The append helpers below are the only writers of canonical bytes: the reflective encoder, the map encoder and
// the VersionRecord fast path all compose them, so every value kind has exactly one encoding.

func appendInt(b []byte, v int64, suffix byte) []byte {
	return append(strconv.AppendInt(b, v, 10), suffix)
}

func appendUint(b []byte, v uint64, suffix byte) []byte {
	return append(strconv.AppendUint(b, v, 10), suffix)
}

// appendLenString appends "<len>:<s>;".
func appendLenString(b []byte, s string) []byte {
	b = append(strconv.AppendInt(b, int64(len(s)), 10), ':')
	b = append(b, s...)
	return append(b, ';')
}

func appendFloatBits(b []byte, f float64) []byte {
	return append(strconv.AppendUint(b, math.Float64bits(f), 16), ';')
}

func appendBool(b []byte, v bool) []byte {
	if v {
		return append(b, "true;"...)
	}
	return append(b, "false;"...)
}

var (
	typeAnyHeader     = typeHeader(reflect.TypeOf((*any)(nil)).Elem())
	typeMapStringAny  = reflect.TypeOf(map[string]any(nil))
	typeVersionRecord = reflect.TypeOf(VersionRecord{})
	typeStringHeader  = typeHeader(reflect.TypeOf(""))
	typeFloat64Header = typeHeader(reflect.TypeOf(float64(0)))
	typeInt64Header   = typeHeader(reflect.TypeOf(int64(0)))
	typeIntHeader     = typeHeader(reflect.TypeOf(int(0)))
	typeBoolHeader    = typeHeader(reflect.TypeOf(false))
)

// appendScalarAny appends what appendCanonical produces for an interface-typed map element holding a basic
// scalar (nil included), without reflection; false means the value needs the reflective encoder.
func appendScalarAny(b []byte, v any) ([]byte, bool) {
	switch x := v.(type) {
	case nil:
		b = append(b, typeAnyHeader...)
		return append(b, "nil;"...), true
	case float64:
		b = append(b, typeAnyHeader...)
		b = append(b, typeFloat64Header...)
		return appendFloatBits(b, x), true
	case int64:
		b = append(b, typeAnyHeader...)
		b = append(b, typeInt64Header...)
		return appendInt(b, x, ';'), true
	case int:
		b = append(b, typeAnyHeader...)
		b = append(b, typeIntHeader...)
		return appendInt(b, int64(x), ';'), true
	case string:
		b = append(b, typeAnyHeader...)
		b = append(b, typeStringHeader...)
		return appendLenString(b, x), true
	case bool:
		b = append(b, typeAnyHeader...)
		b = append(b, typeBoolHeader...)
		return appendBool(b, x), true
	}
	return b, false
}

// appendCanonical appends the canonical encoding of value. It is the single encoder: map[string]any and
// VersionRecord are selected by type and routed to their specialised appenders, which write the same bytes the
// reflective cases below would (pinned by the legacy reference tests and the stored digest fixtures).
func appendCanonical(b []byte, value reflect.Value, active *map[visit]bool) ([]byte, error) {
	if !value.IsValid() {
		return append(b, "nil;"...), nil
	}
	if value.Type() == typeVersionRecord && value.CanInterface() {
		// Scalar-only records (every K-line/extension row) encode without reflection.
		record := value.Interface().(VersionRecord)
		h := recordHasherPool.Get().(*RecordHasher)
		out, ok := h.appendRecord(b, &record)
		recordHasherPool.Put(h)
		if ok {
			return out, nil
		}
	}
	b = append(b, typeHeader(value.Type())...)
	kind := value.Kind()
	if kind == reflect.Map || kind == reflect.Slice || kind == reflect.Pointer {
		if value.IsNil() {
			return append(b, "nil;"...), nil
		}
		var address uintptr
		if kind == reflect.Map {
			address = uintptr(value.UnsafePointer())
		} else {
			address = value.Pointer()
		}
		key := visit{kind, address}
		if *active == nil {
			*active = make(map[visit]bool)
		}
		if (*active)[key] {
			return b, fmt.Errorf("factor: cyclic raw value %s", value.Type())
		}
		(*active)[key] = true
		defer delete(*active, key)
	}
	var err error
	switch kind {
	case reflect.Interface:
		if value.IsNil() {
			return append(b, "nil;"...), nil
		}
		return appendCanonical(b, value.Elem(), active)
	case reflect.Pointer:
		return appendCanonical(b, value.Elem(), active)
	case reflect.Map:
		if value.Type() == typeMapStringAny && value.CanInterface() {
			h := recordHasherPool.Get().(*RecordHasher)
			b, err = h.appendValues(b, value.Interface().(map[string]any), active)
			recordHasherPool.Put(h)
			return b, err
		}
		type entry struct {
			key   []byte
			value reflect.Value
		}
		entries := make([]entry, 0, value.Len())
		for _, key := range value.MapKeys() {
			encoded, err := appendCanonical(nil, key, active)
			if err != nil {
				return b, err
			}
			entries = append(entries, entry{key: encoded, value: value.MapIndex(key)})
		}
		slices.SortFunc(entries, func(a, b entry) int { return bytes.Compare(a.key, b.key) })
		for i := 1; i < len(entries); i++ {
			if bytes.Equal(entries[i-1].key, entries[i].key) {
				return b, fmt.Errorf("factor: map keys have ambiguous logical identity in %s", value.Type())
			}
		}
		for _, item := range entries {
			b = appendInt(b, int64(len(item.key)), ':')
			b = append(b, item.key...)
			if b, err = appendCanonical(b, item.value, active); err != nil {
				return b, err
			}
		}
	case reflect.Slice, reflect.Array:
		b = appendInt(b, int64(value.Len()), ';')
		for i := 0; i < value.Len(); i++ {
			if b, err = appendCanonical(b, value.Index(i), active); err != nil {
				return b, err
			}
		}
	case reflect.Struct:
		t := value.Type()
		for i := 0; i < value.NumField(); i++ {
			if t.Field(i).Tag.Get("hash") == "-" { // derived from identity (e.g. SnapshotSpec.Assets): not content
				continue
			}
			b = append(b, t.Field(i).Name...)
			if b, err = appendCanonical(b, value.Field(i), active); err != nil {
				return b, err
			}
		}
	case reflect.String:
		b = appendLenString(b, value.String())
	case reflect.Bool:
		b = appendBool(b, value.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		b = appendInt(b, value.Int(), ';')
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		b = appendUint(b, value.Uint(), ';')
	case reflect.Float32, reflect.Float64:
		b = appendFloatBits(b, value.Float())
	case reflect.Complex64, reflect.Complex128:
		b = fmt.Appendf(b, "%v;", value.Complex())
	default:
		return b, fmt.Errorf("factor: unsupported raw type %s", value.Type())
	}
	return b, nil
}
