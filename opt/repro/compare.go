// Package repro compares completed backtest artifacts without running an engine.
package repro

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"

	"github.com/shopspring/decimal"
)

const Version = 1

type Comparison struct {
	Version    int         `json:"version"`
	Equal      bool        `json:"equal"`
	Difference *Difference `json:"difference,omitempty"`
}

type Difference struct {
	Path  string `json:"path"`
	Left  *Value `json:"left"`
	Right *Value `json:"right"`
}

// Value preserves numeric precision in clients that parse JSON numbers as
// binary64. A nil Value means the path is absent. JSON "null" is present.
type Value struct {
	JSON      string `json:"json"`
	Truncated bool   `json:"truncated,omitempty"`
}

type Projection struct {
	Version int            `json:"version"`
	Reports map[string]any `json:"reports"`
}

func Compare(ctx context.Context, left, right fs.FS) (Comparison, error) {
	l, err := Load(ctx, left)
	if err != nil {
		return Comparison{}, fmt.Errorf("left report: %w", err)
	}
	r, err := Load(ctx, right)
	if err != nil {
		return Comparison{}, fmt.Errorf("right report: %w", err)
	}
	diff := firstDifference("/reports", l.Reports, r.Reports)
	return Comparison{Version: Version, Equal: diff == nil, Difference: diff}, nil
}

func Load(ctx context.Context, source fs.FS) (Projection, error) {
	dirs, err := reportDirs(source)
	if err != nil {
		return Projection{}, err
	}
	result := Projection{Version: Version, Reports: make(map[string]any, len(dirs))}
	for name, dir := range dirs {
		if err := ctx.Err(); err != nil {
			return Projection{}, err
		}
		report, err := readReport(ctx, source, dir)
		if err != nil {
			return Projection{}, fmt.Errorf("%s: %w", name, err)
		}
		result.Reports[name] = report
	}
	return result, nil
}

func reportDirs(source fs.FS) (map[string]string, error) {
	entries, err := fs.ReadDir(source, ".")
	if err != nil {
		return nil, err
	}
	policies := make(map[string]string)
	main, nested := false, false
	for _, entry := range entries {
		name := entry.Name()
		switch name {
		case "detail.json", "run.json":
			main = true
		case "run":
			_, err := fs.Stat(source, "run/run.json")
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				return nil, err
			}
			nested = err == nil
		default:
			if suffix, ok := strings.CutPrefix(name, "policy_"); ok {
				index, err := strconv.Atoi(suffix)
				if err == nil && index > 0 && strconv.Itoa(index) == suffix {
					policies[name] = name
				}
			}
		}
	}
	kinds := 0
	for _, exists := range []bool{main, nested, len(policies) > 0} {
		if exists {
			kinds++
		}
	}
	if kinds != 1 {
		return nil, errors.New("expected one backtest layout (single report, run/ or policy_N directories)")
	}
	if main {
		return map[string]string{"main": "."}, nil
	}
	if nested {
		return map[string]string{"main": "run"}, nil
	}
	for i := 1; i <= len(policies); i++ {
		if _, ok := policies["policy_"+strconv.Itoa(i)]; !ok {
			return nil, errors.New("policy_N directories must be consecutive from policy_1")
		}
	}
	return policies, nil
}

const maxArtifactBytes = 64 << 20

func openArtifact(source fs.FS, dir, name string) (fs.File, error) {
	path := filepath.ToSlash(filepath.Join(dir, name))
	info, err := fs.Stat(source, path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxArtifactBytes {
		return nil, fmt.Errorf("%s must be a regular file of at most %d MiB", name, maxArtifactBytes>>20)
	}
	return source.Open(path)
}

func decodeObject(ctx context.Context, data []byte) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var object map[string]any
	if err := decoder.Decode(&object); err != nil {
		return nil, err
	}
	if object == nil || !errors.Is(decoder.Decode(new(any)), io.EOF) {
		return nil, errors.New("expected one JSON object")
	}
	if err := normalizeNumbers(ctx, object); err != nil {
		return nil, err
	}
	return object, nil
}

func readObject(ctx context.Context, file fs.File) (map[string]any, error) {
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxArtifactBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxArtifactBytes {
		return nil, errors.New("artifact exceeds size limit")
	}
	return decodeObject(ctx, raw)
}

// Decimal normalization is exact, including numbers outside binary64's safe
// integer range. The coefficient has no trailing zero, and zero has no sign.
func canonicalNumber(text string) (json.Number, error) {
	value, err := decimal.NewFromString(text)
	if err != nil {
		return "", err
	}
	if value.IsZero() {
		return "0", nil
	}
	coefficient := value.Coefficient().String()
	digits := strings.TrimRight(coefficient, "0")
	exponent := int64(value.Exponent()) + int64(len(coefficient)-len(digits))
	if exponent == 0 {
		return json.Number(digits), nil
	}
	return json.Number(digits + "e" + strconv.FormatInt(exponent, 10)), nil
}

func normalizeNumbers(ctx context.Context, value any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	normalize := func(item any) (any, error) {
		if n, ok := item.(json.Number); ok {
			return canonicalNumber(n.String())
		}
		return item, normalizeNumbers(ctx, item)
	}
	switch value := value.(type) {
	case map[string]any:
		for key, item := range value {
			normalized, err := normalize(item)
			if err != nil {
				return err
			}
			value[key] = normalized
		}
	case []any:
		for index, item := range value {
			normalized, err := normalize(item)
			if err != nil {
				return err
			}
			value[index] = normalized
		}
	}
	return nil
}

var pointerEscaper = strings.NewReplacer("~", "~0", "/", "~1")

func sortedKeys(left, right map[string]any) []string {
	keys := make([]string, 0, len(left)+len(right))
	for key := range left {
		keys = append(keys, key)
	}
	for key := range right {
		if _, exists := left[key]; !exists {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys
}

func firstDifference(path string, left, right any) *Difference {
	switch l := left.(type) {
	case map[string]any:
		if r, ok := right.(map[string]any); ok {
			for _, key := range sortedKeys(l, r) {
				next := path + "/" + pointerEscaper.Replace(key)
				lv, lp := l[key]
				rv, rp := r[key]
				if !lp || !rp {
					return &Difference{next, preview(lv, lp), preview(rv, rp)}
				}
				if diff := firstDifference(next, lv, rv); diff != nil {
					return diff
				}
			}
			return nil
		}
	case []any:
		if r, ok := right.([]any); ok {
			for i := 0; i < min(len(l), len(r)); i++ {
				if diff := firstDifference(path+"/"+strconv.Itoa(i), l[i], r[i]); diff != nil {
					return diff
				}
			}
			i := min(len(l), len(r))
			switch {
			case i < len(l):
				return &Difference{path + "/" + strconv.Itoa(i), preview(l[i], true), nil}
			case i < len(r):
				return &Difference{path + "/" + strconv.Itoa(i), nil, preview(r[i], true)}
			}
			return nil
		}
	}
	if reflect.DeepEqual(left, right) {
		return nil
	}
	return &Difference{path, preview(left, true), preview(right, true)}
}

func preview(value any, present bool) *Value {
	if !present {
		return nil
	}
	raw, _ := json.Marshal(value)
	const limit = 512
	return &Value{JSON: string(raw[:min(len(raw), limit)]), Truncated: len(raw) > limit}
}
