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
// must be nil, booleans, strings or finite numbers.
func (s Snapshot) Freeze() (Frozen, error) {
	for _, part := range []map[string]any{s.Market, s.Account, s.Limits} {
		if err := checkValue(reflect.ValueOf(part), 0); err != nil {
			return Frozen{}, fmt.Errorf("advice: snapshot: %w", err)
		}
	}
	all, err1 := canonical(struct {
		AsOfMS  int64          `json:"as_of_ms"`
		Market  map[string]any `json:"market"`
		Account map[string]any `json:"account"`
		Limits  map[string]any `json:"limits"`
	}{s.AsOfMS, s.Market, s.Account, s.Limits})
	market, err2 := canonical([]any{s.AsOfMS, s.Market})
	account, err3 := canonical([]any{s.Account, s.Limits})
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

func checkValue(v reflect.Value, depth int) error {
	if !v.IsValid() {
		return nil
	}
	if depth > maxSnapshotDepth {
		return errors.New("nested too deeply")
	}
	if n, ok := v.Interface().(json.Number); ok {
		if f, err := strconv.ParseFloat(n.String(), 64); err != nil || !finite(f) {
			return errors.New("number is not finite")
		}
		return nil
	}
	if customEncoding(v.Type()) {
		return fmt.Errorf("type %s is not a plain value", v.Type())
	}
	switch v.Kind() {
	case reflect.Bool, reflect.String, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return nil
	case reflect.Float32, reflect.Float64:
		if !finite(v.Float()) {
			return errors.New("number is not finite")
		}
		return nil
	case reflect.Interface:
		return checkValue(v.Elem(), depth)
	case reflect.Slice, reflect.Array:
		return checkList(v, depth)
	case reflect.Map:
		if v.Type().Key().Kind() != reflect.String || customEncoding(v.Type().Key()) {
			return errors.New("map keys must be plain strings")
		}
		for it := v.MapRange(); it.Next(); {
			if err := checkValue(it.Value(), depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	return fmt.Errorf("type %s is not allowed", v.Type())
}

func checkList(v reflect.Value, depth int) error {
	if v.Type().Elem().Kind() == reflect.Uint8 {
		return errors.New("byte strings are not allowed")
	}
	for i := range v.Len() {
		if err := checkValue(v.Index(i), depth+1); err != nil {
			return err
		}
	}
	return nil
}

func customEncoding(t reflect.Type) bool {
	return t.Implements(reflect.TypeFor[json.Marshaler]()) || t.Implements(reflect.TypeFor[encoding.TextMarshaler]())
}
