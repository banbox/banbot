package goods

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// FundamentalFilterName is the registry name of FundamentalFilter.
const FundamentalFilterName = "FundamentalFilter"

// Values of FundamentalFilter.Missing and FundamentalFilter.Sort.
const (
	FinMissingDrop = "drop"
	FinMissingKeep = "keep"
	finSortAsc     = "asc"
	finSortDesc    = "desc"
)

// FundamentalFilter keeps the instruments whose fundamentals figure lies in a range, and optionally ranks them
// by it. The figure is read point-in-time: at the evaluation time T of the refresh only reports published at or
// before T exist (orm.FinTimeline.At), so a back-test never sees a report before its publication.
//
//   - name: FundamentalFilter
//     statement: valuation   # income / balance / cashflow / valuation
//     period: ""             # read view; "" = latest published report (statements) or daily snapshot (valuation)
//     field: market_cap      # "<field>" or "<field>@prev|yoy|growth|yoy_growth"
//     min: 5e9               # written bounds are enforced, 0 included; leave a bound out for none
//     max_age: 10d           # a figure published longer ago than this is treated as missing; default: no
//     #                        limit for fiscal reports, 45d for daily snapshots
//     missing: drop          # drop (default) / keep instruments without a usable figure
//     sort: desc             # asc / desc: order the result by the figure
//     limit: 100             # with sort: keep the first N
type FundamentalFilter struct {
	BaseFilter
	Statement string   `yaml:"statement" mapstructure:"statement"`
	Period    string   `yaml:"period" mapstructure:"period,omitempty"`
	Field     string   `yaml:"field" mapstructure:"field"`
	Min       *float64 `yaml:"min" mapstructure:"min,omitempty"`
	Max       *float64 `yaml:"max" mapstructure:"max,omitempty"`
	MaxAge    string   `yaml:"max_age" mapstructure:"max_age,omitempty"`
	Missing   string   `yaml:"missing" mapstructure:"missing,omitempty"`
	Sort      string   `yaml:"sort" mapstructure:"sort,omitempty"`
	Limit     int      `yaml:"limit" mapstructure:"limit,omitempty"`
}

func init() {
	RegisterFilter(FundamentalFilterName, func(base BaseFilter) IFilter {
		return &FundamentalFilter{BaseFilter: base}
	})
}

// finFilterPlan is the validated form of the configuration.
type finFilterPlan struct {
	ref      orm.FinFieldRef
	maxAgeMS int64
	keep     bool // keep instruments without a usable figure
}

func (f *FundamentalFilter) plan() (*finFilterPlan, *errs.Error) {
	bad := func(format string, args ...any) (*finFilterPlan, *errs.Error) {
		return nil, errs.NewMsg(core.ErrBadConfig, "%s: %s", f.Name, fmt.Sprintf(format, args...))
	}
	if !orm.IsFinStatement(f.Statement) {
		return bad("unknown statement %q, use one of %v", f.Statement, orm.FinStatements())
	}
	if f.Period != "" {
		report := f.Period == orm.FinPeriodReport && orm.FinDefaultPeriod(f.Statement) == orm.FinPeriodReport
		if !report && !slices.Contains(orm.FinPeriods(f.Statement), f.Period) {
			return bad("statement %q has no period %q, use one of %v or leave it empty", f.Statement, f.Period, orm.FinPeriods(f.Statement))
		}
	}
	ref, err := orm.ParseFinFieldRef(f.Field)
	if err != nil {
		return bad("%v", err)
	}
	plan := &finFilterPlan{ref: ref}
	switch f.Missing {
	case "", FinMissingDrop:
	case FinMissingKeep:
		plan.keep = true
	default:
		return bad("missing must be %q or %q, got %q", FinMissingDrop, FinMissingKeep, f.Missing)
	}
	if f.Sort != "" && f.Sort != finSortAsc && f.Sort != finSortDesc {
		return bad("sort must be %q or %q, got %q", finSortAsc, finSortDesc, f.Sort)
	}
	if f.Limit < 0 || (f.Limit > 0 && f.Sort == "") {
		return bad("limit needs sort and must not be negative")
	}
	if f.Min != nil && f.Max != nil && *f.Min > *f.Max {
		return bad("min %v is above max %v", *f.Min, *f.Max)
	}
	for _, bound := range []*float64{f.Min, f.Max} {
		if bound != nil && (math.IsNaN(*bound) || math.IsInf(*bound, 0)) {
			return bad("min and max must be finite numbers")
		}
	}
	if f.MaxAge != "" {
		secs, ageErr := utils2.TFToSecSafe(f.MaxAge)
		if ageErr != nil || secs <= 0 {
			return bad("max_age %q is not a duration like 10d", f.MaxAge)
		}
		plan.maxAgeMS = int64(secs) * 1000
	} else if finKey(f.Statement, f.Period) == finKey(f.Statement, orm.FinPeriodDaily) {
		// daily snapshots are read from a bounded window before the evaluation time: the same bound is the
		// staleness limit, so the answer does not depend on which window happens to be loaded
		plan.maxAgeMS = finDailyLookbackMS
	}
	return plan, nil
}

// Validate checks the configuration when the filter is created.
func (f *FundamentalFilter) Validate() *errs.Error {
	_, err := f.plan()
	return err
}

func (f *FundamentalFilter) Filter(pairs []string, timeMS int64) ([]string, *errs.Error) {
	return nil, errNeedRuntime(f.Name)
}

// finValue is the figure of one instrument at tMS: NaN when no report is visible yet, the visible one is older
// than maxAgeMS, the timeline does not carry the field, or the figure is not stated or not finite.
func finValue(line *orm.FinTimeline, ref orm.FinFieldRef, tMS, maxAgeMS int64) float64 {
	if line == nil {
		return math.NaN()
	}
	cur := line.At(tMS)
	if !cur.OK() || (maxAgeMS > 0 && tMS-cur.PubMS() > maxAgeMS) {
		return math.NaN()
	}
	if ref.Index = line.FieldIndex(ref.Name); ref.Index < 0 {
		return math.NaN()
	}
	val := cur.Get(ref)
	if math.IsInf(val, 0) {
		return math.NaN()
	}
	return val
}

func (f *FundamentalFilter) FilterWithRuntimeDeps(deps *RuntimeDeps, pairs []string, timeMS int64) ([]string, *errs.Error) {
	if deps == nil {
		return nil, errNeedRuntime(f.Name)
	}
	plan, err := f.plan()
	if err != nil {
		return nil, err
	}
	tMS, err := deps.evalTime(f.Name, timeMS)
	if err != nil {
		return nil, err
	}
	if len(pairs) == 0 {
		return pairs, nil
	}
	sids, err := deps.pairSids(pairs)
	if err != nil {
		return nil, err
	}
	lines, err := deps.refData().fin(deps, f.Name, finRequest{statement: f.Statement, period: f.Period,
		fields: []string{plan.ref.Name}, sids: sids, tMS: tMS, lookbackMS: plan.maxAgeMS})
	if err != nil {
		return nil, err
	}
	type scored struct {
		pair string
		val  float64
	}
	known := make([]scored, 0, len(pairs))
	var unknown []string
	missing, outside := 0, 0
	for i, pair := range pairs {
		val := finValue(lines[sids[i]], plan.ref, tMS, plan.maxAgeMS)
		if math.IsNaN(val) {
			missing++
			if plan.keep {
				unknown = append(unknown, pair)
			}
			continue
		}
		if (f.Min != nil && val < *f.Min) || (f.Max != nil && val > *f.Max) {
			outside++
			continue
		}
		known = append(known, scored{pair, val})
	}
	if f.Sort != "" {
		desc := f.Sort == finSortDesc
		slices.SortStableFunc(known, func(a, b scored) int {
			order := cmp.Compare(a.val, b.val)
			if desc {
				order = -order
			}
			if order != 0 {
				return order
			}
			return cmp.Compare(a.pair, b.pair)
		})
	}
	res := make([]string, 0, len(known)+len(unknown))
	for _, item := range known {
		res = append(res, item.pair)
	}
	if f.Sort != "" {
		// instruments without a figure cannot be ranked: they follow the ranked ones, in input order
		res = append(res, unknown...)
		if f.Limit > 0 && f.Limit < len(res) {
			res = res[:f.Limit]
		}
	} else if len(unknown) > 0 {
		keep := make(map[string]bool, len(res)+len(unknown))
		for _, pair := range res {
			keep[pair] = true
		}
		for _, pair := range unknown {
			keep[pair] = true
		}
		res = res[:0]
		for _, pair := range pairs {
			if keep[pair] {
				res = append(res, pair)
			}
		}
	}
	if runtimeShowLog(deps) {
		log.Info("FundamentalFilter", zap.String("statement", f.Statement), zap.String("field", f.Field),
			zap.Int64("asof", tMS), zap.Int("in", len(pairs)), zap.Int("out", len(res)),
			zap.Int("no_figure", missing), zap.Int("out_of_range", outside))
	}
	return res, nil
}
