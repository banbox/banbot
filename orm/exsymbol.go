package orm

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banbot/pkg/stats"
)

// aggRules are the resampling aggregation rules by name (RegisterAggRule); fieldAggRules the default rule name of
// a series field (RegisterFieldAggRule). Both are extension registries filled at assembly time.
var (
	aggRules      = registry.New[string, AggRuleFunc]("aggregation rule")
	fieldAggRules = registry.New[string, string]("field aggregation rule")
)

func init() {
	for name, fn := range map[string]AggRuleFunc{
		"min": aggMin, "max": aggMax, "last": aggLast, "first": aggFirst, "sum": aggSum, "avg": aggAvg, "mid": aggMid,
	} {
		aggRules.Set(name, fn)
	}
}

type AggRuleFunc func(rows []*DataRecord, field SeriesField) (any, error)

// RegisterFieldAggRule registers the default resampling aggregation rule name
// (such as "last") for a series field when ExSymbol.AggRules has no override.
func RegisterFieldAggRule(field, rule string) bool {
	field = strings.TrimSpace(field)
	rule = strings.ToLower(strings.TrimSpace(rule))
	if field == "" || rule == "" {
		return false
	}
	if _, ok := GetAggRuleFunc(rule); !ok {
		return false
	}
	fieldAggRules.Set(field, rule)
	return true
}

func GetFieldAggRule(field string) (string, bool) {
	return fieldAggRules.Lookup(strings.TrimSpace(field))
}

func (s *Instrument) GetValidStart(startMS int64) int64 {
	return max(s.ListMs, startMS)
}

// ToShort is the display name of the instrument: "BASE/QUOTE.P" for a perpetual settled in its quote currency,
// "BASE/QUOTE.YYMMDD" for a dated contract settled in its quote currency, the symbol otherwise. It is built
// from the instrument's fields, never by taking the symbol apart.
func (s *Instrument) ToShort() string {
	if s.Base == "" || s.Quote == "" || s.Inverse || s.Settle != s.Quote {
		return s.Symbol
	}
	switch s.Kind {
	case KindPerp:
		return s.Base + "/" + s.Quote + ".P"
	case KindFuture:
		if s.Expiry > 0 {
			return s.Base + "/" + s.Quote + "." + time.UnixMilli(s.Expiry).UTC().Format("060102")
		}
	}
	return s.Symbol
}

func (s *Instrument) AggRule(col string) string {
	rules := s.AggRuleMap()
	if rule, ok := rules[col]; ok {
		return normalizeAggRule(rule)
	}
	return "last"
}

func (s *Instrument) AggRuleMap() map[string]string {
	if s == nil || strings.TrimSpace(s.AggRules) == "" {
		return nil
	}
	var rules map[string]string
	if err := json.Unmarshal([]byte(s.AggRules), &rules); err != nil {
		return nil
	}
	for col, rule := range rules {
		rules[col] = normalizeAggRule(rule)
	}
	return rules
}

func (s *Instrument) SetAggRules(rules map[string]string) error {
	if len(rules) == 0 {
		s.AggRules = ""
		return nil
	}
	clean := make(map[string]string, len(rules))
	for col, rule := range rules {
		col = strings.TrimSpace(col)
		if col == "" {
			continue
		}
		rule = strings.ToLower(strings.TrimSpace(rule))
		if rule == "" {
			rule = "last"
		}
		clean[col] = rule
	}
	data, err := json.Marshal(clean)
	if err != nil {
		return err
	}
	s.AggRules = string(data)
	return nil
}

func normalizeAggRule(rule string) string {
	rule = strings.ToLower(strings.TrimSpace(rule))
	if _, ok := aggRules.Lookup(rule); ok {
		return rule
	}
	return "last"
}

func RegisterAggRule(name string, fn AggRuleFunc) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" || fn == nil {
		return false
	}
	aggRules.Set(name, fn)
	return true
}

func GetAggRuleFunc(name string) (AggRuleFunc, bool) {
	raw := strings.ToLower(strings.TrimSpace(name))
	name = normalizeAggRule(raw)
	if name != raw {
		return nil, false
	}
	return aggRules.Lookup(name)
}

func aggFirst(rows []*DataRecord, field SeriesField) (any, error) {
	return aggEdge(rows, field, true)
}

func aggLast(rows []*DataRecord, field SeriesField) (any, error) {
	return aggEdge(rows, field, false)
}

func aggEdge(rows []*DataRecord, field SeriesField, first bool) (any, error) {
	for i := 0; i < len(rows); i++ {
		idx := i
		if !first {
			idx = len(rows) - 1 - i
		}
		if rows[idx] == nil || rows[idx].Values == nil {
			continue
		}
		if val, ok := rows[idx].Values[field.Name]; ok {
			return val, nil
		}
	}
	return nil, fmt.Errorf("series field %q has no values", field.Name)
}

func aggMin(rows []*DataRecord, field SeriesField) (any, error) {
	val, ok, hasNull, err := aggFloatSeed(rows, field)
	if err != nil {
		return nil, err
	}
	if !ok {
		if hasNull {
			return nil, nil
		}
		return nil, fmt.Errorf("series field %q has no values", field.Name)
	}
	for _, row := range rows {
		cur, _, ok, err := aggFloatValue(row, field)
		if err != nil {
			return nil, err
		}
		if ok && cur < val {
			val = cur
		}
	}
	return aggNumericResult(field, val), nil
}

func aggMax(rows []*DataRecord, field SeriesField) (any, error) {
	val, ok, hasNull, err := aggFloatSeed(rows, field)
	if err != nil {
		return nil, err
	}
	if !ok {
		if hasNull {
			return nil, nil
		}
		return nil, fmt.Errorf("series field %q has no values", field.Name)
	}
	for _, row := range rows {
		cur, _, ok, err := aggFloatValue(row, field)
		if err != nil {
			return nil, err
		}
		if ok && cur > val {
			val = cur
		}
	}
	return aggNumericResult(field, val), nil
}

func aggSum(rows []*DataRecord, field SeriesField) (any, error) {
	total := 0.0
	seen := false
	hasNull := false
	for _, row := range rows {
		val, present, ok, err := aggFloatValue(row, field)
		if err != nil {
			return nil, err
		}
		if present && !ok {
			hasNull = true
			continue
		}
		if ok {
			total += val
			seen = true
		}
	}
	if !seen {
		if hasNull {
			return nil, nil
		}
		return nil, fmt.Errorf("series field %q has no values", field.Name)
	}
	return aggNumericResult(field, total), nil
}

func aggAvg(rows []*DataRecord, field SeriesField) (any, error) {
	total := 0.0
	count := 0
	hasNull := false
	for _, row := range rows {
		val, present, ok, err := aggFloatValue(row, field)
		if err != nil {
			return nil, err
		}
		if present && !ok {
			hasNull = true
			continue
		}
		if ok {
			total += val
			count++
		}
	}
	if count == 0 {
		if hasNull {
			return nil, nil
		}
		return nil, fmt.Errorf("series field %q has no values", field.Name)
	}
	return aggNumericResult(field, total/float64(count)), nil
}

func aggMid(rows []*DataRecord, field SeriesField) (any, error) {
	minVal, ok, hasNull, err := aggFloatSeed(rows, field)
	if err != nil {
		return nil, err
	}
	if !ok {
		if hasNull {
			return nil, nil
		}
		return nil, fmt.Errorf("series field %q has no values", field.Name)
	}
	maxVal := minVal
	for _, row := range rows {
		val, _, ok, err := aggFloatValue(row, field)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		if val < minVal {
			minVal = val
		}
		if val > maxVal {
			maxVal = val
		}
	}
	return aggNumericResult(field, (minVal+maxVal)/2), nil
}

func aggFloatSeed(rows []*DataRecord, field SeriesField) (float64, bool, bool, error) {
	hasNull := false
	for _, row := range rows {
		val, present, ok, err := aggFloatValue(row, field)
		if err != nil {
			return 0, false, hasNull, err
		}
		if present && !ok {
			hasNull = true
			continue
		}
		if ok {
			return val, true, hasNull, nil
		}
	}
	return 0, false, hasNull, nil
}

func aggFloatValue(row *DataRecord, field SeriesField) (float64, bool, bool, error) {
	if row == nil || row.Values == nil {
		return 0, false, false, nil
	}
	val, ok := row.Values[field.Name]
	if !ok {
		return 0, false, false, nil
	}
	if val == nil {
		return 0, true, false, nil
	}
	num, err := stats.ToFloat64(val)
	if err != nil {
		return 0, true, false, err
	}
	return num, true, true, nil
}

func aggNumericResult(field SeriesField, val float64) any {
	if field.Type == "int" {
		return int64(val)
	}
	return val
}
