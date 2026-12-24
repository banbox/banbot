package advice

import (
	"bytes"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
)

// Snapshot is what the model may see. Market holds only market data visible at the decision time; Account
// holds ratios only, unless the user allows amounts to be shared; Limits are the caps of the strategy or
// configuration, for the model's information (code enforces them through Bounds).
type Snapshot struct {
	AsOfMS  int64
	Market  map[string]any
	Account map[string]any
	Limits  map[string]any
}

// Frozen is the canonical form of a Snapshot. MarketHash covers the time and market data; AccountHash
// covers account and limits, which a replay may see differently.
type Frozen struct {
	JSON                    []byte
	MarketHash, AccountHash string
}

const (
	maxSnapshotBytes = 256 << 10
	maxSnapshotDepth = 16
)

// Freeze renders the snapshot as canonical JSON. Containers may be string-keyed maps and slices; leaves
// must be nil, booleans, strings or finite numbers. A nil map or slice is the same as an empty one.
func (s Snapshot) Freeze() (Frozen, error) {
	var parts [3]any
	for i, part := range []map[string]any{s.Market, s.Account, s.Limits} {
		v, err := normalize(reflect.ValueOf(part), 0)
		if err != nil {
			return Frozen{}, fmt.Errorf("advice: snapshot: %w", err)
		}
		parts[i] = v
	}
	all, err1 := canonical(struct {
		AsOfMS  int64 `json:"as_of_ms"`
		Market  any   `json:"market"`
		Account any   `json:"account"`
		Limits  any   `json:"limits"`
	}{s.AsOfMS, parts[0], parts[1], parts[2]})
	market, err2 := canonical([]any{s.AsOfMS, parts[0]})
	account, err3 := canonical([]any{parts[1], parts[2]})
	if err := errors.Join(err1, err2, err3); err != nil {
		return Frozen{}, fmt.Errorf("advice: snapshot: %w", err)
	}
	if len(all) > maxSnapshotBytes {
		return Frozen{}, fmt.Errorf("advice: snapshot exceeds %d bytes", maxSnapshotBytes)
	}
	return Frozen{JSON: all, MarketHash: hashHex(market), AccountHash: hashHex(account)}, nil
}

func canonical(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func hashHex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// normalize checks a value and returns it with maps as map[string]any and slices as []any.
func normalize(v reflect.Value, depth int) (any, error) {
	if !v.IsValid() {
		return nil, nil
	}
	if depth > maxSnapshotDepth {
		return nil, errors.New("nested too deeply")
	}
	if n, ok := v.Interface().(json.Number); ok {
		if f, err := strconv.ParseFloat(n.String(), 64); err != nil || !finite(f) {
			return nil, errors.New("number is not finite")
		}
		return n, nil
	}
	if customEncoding(v.Type()) {
		return nil, fmt.Errorf("type %s is not a plain value", v.Type())
	}
	switch v.Kind() {
	case reflect.Bool, reflect.String, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return v.Interface(), nil
	case reflect.Float32, reflect.Float64:
		if !finite(v.Float()) {
			return nil, errors.New("number is not finite")
		}
		return v.Interface(), nil
	case reflect.Interface:
		return normalize(v.Elem(), depth)
	case reflect.Slice, reflect.Array:
		return normalizeList(v, depth)
	case reflect.Map:
		return normalizeMap(v, depth)
	}
	return nil, fmt.Errorf("type %s is not allowed", v.Type())
}

func normalizeList(v reflect.Value, depth int) (any, error) {
	if v.Type().Elem().Kind() == reflect.Uint8 {
		return nil, errors.New("byte strings are not allowed")
	}
	out := make([]any, v.Len())
	for i := range out {
		item, err := normalize(v.Index(i), depth+1)
		if err != nil {
			return nil, err
		}
		out[i] = item
	}
	return out, nil
}

func normalizeMap(v reflect.Value, depth int) (any, error) {
	if v.Type().Key().Kind() != reflect.String || customEncoding(v.Type().Key()) {
		return nil, errors.New("map keys must be plain strings")
	}
	out := map[string]any{}
	for it := v.MapRange(); it.Next(); {
		item, err := normalize(it.Value(), depth+1)
		if err != nil {
			return nil, err
		}
		out[it.Key().String()] = item
	}
	return out, nil
}

func customEncoding(t reflect.Type) bool {
	return t.Implements(reflect.TypeFor[json.Marshaler]()) || t.Implements(reflect.TypeFor[encoding.TextMarshaler]())
}
