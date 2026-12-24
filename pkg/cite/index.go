package cite

import (
	"encoding/json"
	"math"
	"slices"
	"strconv"
	"strings"
)

const (
	maxNodes       = 1 << 20
	maxStringBytes = 4 << 20
	maxDepth       = 64
)

// budget bounds the work spent reading all sources.
type budget struct {
	nodes, bytes int
	exhausted    bool
}

func newBudget() *budget { return &budget{nodes: maxNodes, bytes: maxStringBytes} }

// values are the numbers of one source, sorted.
type values struct {
	num  []float64 // as held
	pct  []float64 // written with a percent sign, in percent units
	loss []float64 // magnitudes held under a drawdown or loss key, which an answer may write as negative
}

func indexData(data any, b *budget) *values {
	v := &values{}
	v.walk(data, false, 0, b)
	v.sort()
	return v
}

func (v *values) sort() {
	slices.Sort(v.num)
	slices.Sort(v.pct)
	slices.Sort(v.loss)
}

func (v *values) walk(data any, loss bool, depth int, b *budget) {
	if b.nodes--; b.nodes < 0 || depth > maxDepth {
		b.exhausted = true
		return
	}
	switch x := data.(type) {
	case map[string]any:
		for key, item := range x {
			before := len(v.num)
			v.walk(item, loss || lossKey(key), depth+1, b)
			if percentKey(key) && isNumber(item) {
				v.pct = append(v.pct, v.num[before:]...)
			}
		}
	case []any:
		for _, item := range x {
			v.walk(item, loss, depth+1, b)
		}
	case []map[string]any:
		for _, item := range x {
			v.walk(item, loss, depth+1, b)
		}
	case float64:
		v.add(x, loss)
	case float32:
		v.add(float64(x), loss)
	case int:
		v.add(float64(x), loss)
	case int32:
		v.add(float64(x), loss)
	case int64:
		v.add(float64(x), loss)
	case uint64:
		v.add(float64(x), loss)
	case json.Number:
		if f, err := x.Float64(); err == nil {
			v.add(f, loss)
		}
	case string:
		if len(x) > b.bytes {
			x, b.exhausted = x[:b.bytes], true
		}
		b.bytes -= len(x)
		v.addText(x, loss)
	}
}

func lossKey(key string) bool {
	k := strings.ToLower(key)
	return strings.Contains(k, "drawdown") || strings.Contains(k, "draw_down") || strings.Contains(k, "loss") ||
		strings.Contains(k, "maxdd") || strings.Contains(k, "回撤") || strings.Contains(k, "亏")
}

// percentKey reports a field holding percent units, which an answer may write as a ratio.
func percentKey(key string) bool {
	k := strings.ToLower(key)
	return strings.HasSuffix(k, "pct") || strings.HasSuffix(k, "percent") || strings.HasSuffix(k, "_pct")
}

func isNumber(v any) bool {
	switch v.(type) {
	case float64, float32, int, int32, int64, uint64, json.Number:
		return true
	}
	return false
}

func (v *values) add(f float64, loss bool) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return
	}
	v.num = append(v.num, f)
	if loss {
		v.loss = append(v.loss, math.Abs(f))
	}
}

// addText reads the numbers written in a string.
func (v *values) addText(s string, loss bool) {
	if !strings.ContainsAny(s, "0123456789０１２３４５６７８９") {
		return
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		v.add(f, loss)
		return
	}
	t := decode(s)
	for i := 0; i < len(t.r); {
		if !isDigit(t.r[i]) {
			i++
			continue
		}
		if next := skipDate(t, i); next > i {
			i = next
			continue
		}
		l, next, ok := lex(t, i)
		i = next
		if !ok {
			for i < len(t.r) && (isDigit(t.r[i]) || isLetter(t.r[i])) {
				i++
			}
			continue
		}
		f := l.val * l.scale
		if l.sign < 0 {
			f = -f
		}
		switch {
		case l.pct:
			v.pct = append(v.pct, f)
			if loss {
				v.loss = append(v.loss, math.Abs(f))
			}
		case l.permille:
			v.pct = append(v.pct, f/10)
		default:
			v.add(f, loss)
		}
		if l.grouped { // "100,250" may also be two fields of a CSV row
			v.addFields(string(t.r[l.body:l.bodyEnd]))
		}
	}
}

func (v *values) addFields(s string) {
	for _, part := range strings.Split(s, ",") {
		if f, err := strconv.ParseFloat(part, 64); err == nil && !strings.HasPrefix(part, "0") {
			v.add(f, false)
		}
	}
}

// skipDate returns the index after a date or clock time starting at i, or i.
func skipDate(t text, i int) int {
	run := func(k int) int {
		for isDigit(t.at(k)) {
			k++
		}
		return k
	}
	j := run(i)
	sep := t.at(j)
	switch {
	case sep == ':' && j-i <= 2:
	case (sep == '-' || sep == '/') && j-i == 4:
	default:
		return i
	}
	for t.at(j) == sep && isDigit(t.at(j+1)) {
		j = run(j + 1)
	}
	return j
}

// has reports whether the source holds n within tol, converting between percent and fraction.
func (v *values) has(n *number, tol float64) bool {
	signs := []float64{1, -1}
	if n.sign != 0 {
		signs = []float64{float64(n.sign)}
	}
	if n.sign < 0 && v.holds(n, n.mag, tol, v.loss, nil) {
		return true
	}
	for _, s := range signs {
		if v.holds(n, s*n.mag, tol, v.num, v.pct) {
			return true
		}
	}
	return false
}

func (v *values) holds(n *number, x, tol float64, num, pct []float64) bool {
	switch {
	case n.pct:
		return sortedHas(num, x, tol) || sortedHas(pct, x, tol) || fraction(num, x/100, tol/100)
	case n.permille:
		return fraction(num, x/1000, tol/1000) || sortedHas(pct, x/10, tol/10)
	case n.unit && sortedHas(num, x/1e4, tol/1e4):
		return true
	}
	return sortedHas(num, x, tol) || sortedHas(pct, x*100, tol*100)
}

// fraction looks for x as a ratio: a non-integer, or an integer no larger than 1.
func fraction(s []float64, x, tol float64) bool {
	i, _ := slices.BinarySearch(s, x-tol)
	for end := i + 64; i < len(s) && i < end && s[i] <= x+tol; i++ {
		if f := s[i]; math.Abs(f) <= 1 || f != math.Trunc(f) {
			return true
		}
	}
	return false
}
