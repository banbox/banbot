package fcore

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"

	"github.com/banbox/banbot/pkg/stats"
)

// Validity classifies a derived Numeric. It is a compact enum whose textual
// names (see String) are the only form that is persisted, hashed or sent over
// JSON. The zero value is the unset state and renders as "".
type Validity uint8

const (
	validityUnset Validity = iota
	Valid
	Missing
	Null
	NotNumeric
	NonFinite
	Warmup
	// Stale marks a value that exists but is older than the node allows: a fundamentals report past its
	// staleness limit, or an as-of observation rejected by Fresh. Like every non-Valid state it is excluded
	// from cross-sectional statistics.
	Stale
)

var validityNames = [...]string{"", "valid", "missing", "null", "not-numeric", "non-finite", "warmup", "stale"}

func (v Validity) String() string {
	if int(v) < len(validityNames) {
		return validityNames[v]
	}
	return "invalid(" + strconv.Itoa(int(v)) + ")"
}

// MarshalText makes the name the JSON form for both values and map keys.
func (v Validity) MarshalText() ([]byte, error) {
	if int(v) >= len(validityNames) {
		return nil, fmt.Errorf("factor: unknown validity %d", uint8(v))
	}
	return []byte(validityNames[v]), nil
}

func (v *Validity) UnmarshalText(b []byte) error {
	for i, name := range validityNames {
		if name == string(b) {
			*v = Validity(i)
			return nil
		}
	}
	return fmt.Errorf("factor: unknown validity %q", b)
}

// Numeric is an explicit derived view. The original Values map is retained.
type Numeric struct {
	Value    float64
	Validity Validity
}

// MarshalJSON keeps invalid derived numbers expressible as JSON without
// changing raw Values or collapsing their NULL/missing distinctions.
func (n Numeric) MarshalJSON() ([]byte, error) {
	var value *float64
	if n.Validity == Valid && stats.IsFinite(n.Value) {
		value = &n.Value
	}
	return json.Marshal(struct {
		Value    *float64
		Validity Validity
	}{value, n.Validity})
}
func (n *Numeric) UnmarshalJSON(raw []byte) error {
	var value struct {
		Value    *float64
		Validity Validity
	}
	if err := json.Unmarshal(raw, &value); err != nil {
		return err
	}
	n.Validity = value.Validity
	n.Value = math.NaN()
	if value.Value != nil {
		n.Value = *value.Value
	}
	return nil
}

func Number(values map[string]any, field string) Numeric {
	value, exists := values[field]
	if !exists {
		return Numeric{math.NaN(), Missing}
	}
	switch x := value.(type) {
	case nil:
		return Numeric{math.NaN(), Null}
	case float64: // the K-line / extension scalar types skip reflection
		return numeric(x)
	case int64:
		return numeric(float64(x))
	case int:
		return numeric(float64(x))
	}
	v := reflect.ValueOf(value)
	var number float64
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		number = float64(v.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		number = float64(v.Uint())
	case reflect.Float32, reflect.Float64:
		number = v.Float()
	default:
		return Numeric{math.NaN(), NotNumeric}
	}
	return numeric(number)
}

func numeric(value float64) Numeric {
	if !stats.IsFinite(value) {
		return Numeric{math.NaN(), NonFinite}
	}
	return Numeric{value, Valid}
}

func normalized(value Numeric) Numeric {
	if value.Validity != Valid {
		value.Value = math.NaN()
		return value
	}
	return numeric(value.Value)
}
