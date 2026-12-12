package orm

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"gopkg.in/yaml.v3"
)

// Importing historical rule versions. A venue's market table only describes the present, so the dated history a
// backtest needs (the minimum order value of 2022, the tick of 2020, ...) comes from a file the user maintains or
// from a provider that implements exg.MarketHistoryProvider. Each dated row becomes one version of the instrument
// in the master (instrument_ver / instrument_q) with its effective time; the live sync keeps appending the real
// changes from now on.

// RuleFacts are the rule facts a dated row can change. A nil field keeps the value of the version before it.
type RuleFacts struct {
	Tick        *float64 `yaml:"tick"`
	Lot         *float64 `yaml:"lot"`
	QtyStep     *float64 `yaml:"qty_step"`
	MinQty      *float64 `yaml:"min_qty"`
	MaxQty      *float64 `yaml:"max_qty"`
	MinNotional *float64 `yaml:"min_notional"`
	MinBuyQty   *float64 `yaml:"min_buy_qty"`
	BuyQtyStep  *float64 `yaml:"buy_qty_step"`
	Multiplier  *float64 `yaml:"multiplier"`
	MarginRate  *float64 `yaml:"margin_rate"`
	MaxLeverage *float64 `yaml:"max_leverage"`
	Maker       *float64 `yaml:"maker"`
	Taker       *float64 `yaml:"taker"`
}

// ruleFactNames are the columns of the CSV form, in the order the documentation lists them.
var ruleFactNames = []string{"tick", "lot", "qty_step", "min_qty", "max_qty", "min_notional", "min_buy_qty",
	"buy_qty_step", "multiplier", "margin_rate", "max_leverage", "maker", "taker"}

func (f *RuleFacts) fields() map[string]**float64 {
	return map[string]**float64{"tick": &f.Tick, "lot": &f.Lot, "qty_step": &f.QtyStep, "min_qty": &f.MinQty,
		"max_qty": &f.MaxQty, "min_notional": &f.MinNotional, "min_buy_qty": &f.MinBuyQty, "buy_qty_step": &f.BuyQtyStep,
		"multiplier": &f.Multiplier, "margin_rate": &f.MarginRate, "max_leverage": &f.MaxLeverage, "maker": &f.Maker, "taker": &f.Taker}
}

// validate rejects negative and non-finite values.
func (f RuleFacts) validate() error {
	for name, p := range f.fields() {
		if *p != nil && (**p < 0 || math.IsNaN(**p) || math.IsInf(**p, 0)) {
			return fmt.Errorf("%s must be a finite number >= 0", name)
		}
	}
	return nil
}

// apply sets the given facts on a copy of a version. A zero value is a value: it clears the fact (unknown).
func (f RuleFacts) apply(ins *Instrument) {
	set := func(p *float64, dst *float64) {
		if p != nil {
			*dst = *p
		}
	}
	set(f.Tick, &ins.Tick)
	set(f.Lot, &ins.Lot)
	set(f.QtyStep, &ins.Rules.QtyStep)
	set(f.MinQty, &ins.MinQty)
	set(f.MaxQty, &ins.Rules.MaxQty)
	set(f.MinNotional, &ins.Rules.MinNotional)
	set(f.MinBuyQty, &ins.Rules.MinBuyQty)
	set(f.BuyQtyStep, &ins.Rules.BuyQtyStep)
	set(f.Multiplier, &ins.Multiplier)
	set(f.MarginRate, &ins.MarginRate)
	set(f.MaxLeverage, &ins.MaxLeverage)
	set(f.Maker, &ins.Maker)
	set(f.Taker, &ins.Taker)
	if f.Maker != nil || f.Taker != nil {
		ins.Fees.RatesKnown = true
	}
}

// RuleVersionSpec is one dated row of a rule history file: the facts of (Venue, Symbol) from FromMS on.
type RuleVersionSpec struct {
	Venue   string
	Symbol  string
	FromMS  int64
	Facts   RuleFacts
	srcLine string
}

type ruleVersionYAML struct {
	Venue     string `yaml:"venue"`
	Symbol    string `yaml:"symbol"`
	From      any    `yaml:"from"`
	RuleFacts `yaml:",inline"`
}

type ruleFileYAML struct {
	Venue string            `yaml:"venue"`
	Rules []ruleVersionYAML `yaml:"rules"`
}

func parseRuleTime(v any) (int64, error) {
	switch t := v.(type) {
	case nil:
		return 0, errors.New("from is required")
	case int:
		return normalizeEpoch(int64(t)), nil
	case int64:
		return normalizeEpoch(t), nil
	case float64:
		return normalizeEpoch(int64(t)), nil
	case time.Time:
		return t.UnixMilli(), nil
	case string:
		text := strings.TrimSpace(t)
		if text == "" {
			return 0, errors.New("from is required")
		}
		if n, err := strconv.ParseInt(text, 10, 64); err == nil && len(text) >= 10 {
			return normalizeEpoch(n), nil
		}
		return btime.ParseTimeMSInLocation(text, time.UTC)
	}
	return 0, fmt.Errorf("from: unsupported value %v", v)
}

// normalizeEpoch reads a Unix timestamp in seconds or milliseconds.
func normalizeEpoch(n int64) int64 {
	if n > 0 && n < 100_000_000_000 {
		return n * 1000
	}
	return n
}

// ParseRuleVersions reads a rule history file. format is "yaml" or "csv" ("" = by the first byte: `venue,` or
// `symbol,` header = CSV). defaultVenue fills rows without a venue.
//
// YAML:
//
//	venue: binance            # default venue of the rows (optional)
//	rules:
//	  - {symbol: "BTC/USDT:USDT", from: 2019-09-13, tick: 0.1, min_qty: 0.001, min_notional: 5}
//	  - {symbol: "BTC/USDT:USDT", from: 2023-07-18, min_notional: 100}
//
// CSV: a header row with `symbol`, `from` and any of the fact names (`venue` is optional), one dated row per line;
// an empty cell keeps the value of the version before it.
func ParseRuleVersions(data []byte, format, defaultVenue string) ([]RuleVersionSpec, error) {
	format = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(format), "."))
	if format == "" {
		head := strings.ToLower(strings.TrimSpace(string(data[:min(len(data), 64)])))
		if strings.HasPrefix(head, "symbol,") || strings.HasPrefix(head, "venue,") {
			format = "csv"
		} else {
			format = "yaml"
		}
	}
	var out []RuleVersionSpec
	switch format {
	case "yaml", "yml":
		var file ruleFileYAML
		dec := yaml.NewDecoder(bytes.NewReader(data))
		dec.KnownFields(true)
		if err := dec.Decode(&file); err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("rule history yaml: %w", err)
		}
		if file.Venue != "" {
			defaultVenue = file.Venue
		}
		for i, row := range file.Rules {
			spec := RuleVersionSpec{Venue: row.Venue, Symbol: row.Symbol, Facts: row.RuleFacts, srcLine: fmt.Sprintf("rules[%d]", i)}
			var err error
			if spec.FromMS, err = parseRuleTime(row.From); err != nil {
				return nil, fmt.Errorf("rule history %s: %w", spec.srcLine, err)
			}
			out = append(out, spec)
		}
	case "csv":
		reader := csv.NewReader(bytes.NewReader(data))
		reader.FieldsPerRecord = -1
		reader.TrimLeadingSpace = true
		records, err := reader.ReadAll()
		if err != nil {
			return nil, fmt.Errorf("rule history csv: %w", err)
		}
		if len(records) == 0 {
			return nil, errors.New("rule history csv: header row is required")
		}
		cols := map[string]int{}
		for i, name := range records[0] {
			name = strings.ToLower(strings.TrimSpace(strings.TrimPrefix(name, "\uFEFF")))
			if _, dup := cols[name]; dup {
				return nil, fmt.Errorf("rule history csv: duplicate column %q", name)
			}
			cols[name] = i
		}
		known := map[string]bool{"venue": true, "symbol": true, "from": true}
		for _, name := range ruleFactNames {
			known[name] = true
		}
		for name := range cols {
			if !known[name] {
				return nil, fmt.Errorf("rule history csv: unknown column %q", name)
			}
		}
		for _, need := range []string{"symbol", "from"} {
			if _, ok := cols[need]; !ok {
				return nil, fmt.Errorf("rule history csv: column %q is required", need)
			}
		}
		for ln, rec := range records[1:] {
			cell := func(name string) string {
				if i, ok := cols[name]; ok && i < len(rec) {
					return strings.TrimSpace(rec[i])
				}
				return ""
			}
			if len(rec) == 1 && strings.TrimSpace(rec[0]) == "" {
				continue
			}
			spec := RuleVersionSpec{Venue: cell("venue"), Symbol: cell("symbol"), srcLine: fmt.Sprintf("line %d", ln+2)}
			var err error
			if spec.FromMS, err = parseRuleTime(cell("from")); err != nil {
				return nil, fmt.Errorf("rule history %s: %w", spec.srcLine, err)
			}
			for name, p := range spec.Facts.fields() {
				text := cell(name)
				if text == "" {
					continue
				}
				v, err := strconv.ParseFloat(text, 64)
				if err != nil {
					return nil, fmt.Errorf("rule history %s: %s: %w", spec.srcLine, name, err)
				}
				*p = &v
			}
			out = append(out, spec)
		}
	default:
		return nil, fmt.Errorf("rule history: unknown format %q (yaml or csv)", format)
	}
	for i := range out {
		if out[i].Venue == "" {
			out[i].Venue = defaultVenue
		}
		if out[i].Venue == "" || out[i].Symbol == "" {
			return nil, fmt.Errorf("rule history %s: venue and symbol are required", out[i].srcLine)
		}
		if out[i].FromMS <= 0 {
			return nil, fmt.Errorf("rule history %s: from must be after 1970", out[i].srcLine)
		}
		if err := out[i].Facts.validate(); err != nil {
			return nil, fmt.Errorf("rule history %s: %w", out[i].srcLine, err)
		}
	}
	return out, nil
}

// RuleImportReport summarises ImportRuleVersions.
type RuleImportReport struct {
	Rows        int      // dated rows given
	Instruments int      // instruments they belong to
	Written     int      // versions written (new or replacing a version of the same time)
	Replaced    int      // of those, versions that replaced a stored version of the same time
	Unchanged   int      // rows whose facts equal the version they follow or the stored version of their time
	Unknown     []string // venue:symbol that are not in the master
	Rejected    []string // rows dated at or after the instrument's current version
}

// ImportRuleVersions writes the dated rows as versions of their instruments. Each row takes the facts of the
// version in effect just before its time (stored or imported earlier in the same call; the earliest stored version
// when the row predates them all) and changes the facts it names, so a row lists only what changed. The row's time
// becomes the version's effective time (Instrument.Ver). Rows are history: a row at or after the instrument's
// current version is rejected (the live sync owns the present), and nothing else of the instrument changes, in the
// master or in the catalog. A row whose facts equal the version before it is not written. Re-importing the same file
// writes nothing. dryRun reports what would be written.
//
// QuestDB: rows are inserted with their own timestamps (DEDUP UPSERT KEYS(sid, ts) makes a repeat idempotent) and the
// call returns after every written row is visible; a visibility timeout is an error and the written rows stay.
func (q *CatalogQueries) ImportRuleVersions(ctx context.Context, specs []RuleVersionSpec, dryRun bool) (*RuleImportReport, error) {
	if q == nil || q.symbolState() == nil {
		return nil, errors.New("import rule versions: an instrument catalog is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	state := q.symbolState()
	report := &RuleImportReport{Rows: len(specs)}
	byInstrument := map[int32][]RuleVersionSpec{}
	loaded := map[string]bool{}
	for _, spec := range specs {
		if !loaded[spec.Venue] {
			if err := q.LoadVenue(spec.Venue); err != nil {
				return report, fmt.Errorf("load venue %s: %w", spec.Venue, err)
			}
			loaded[spec.Venue] = true
		}
		ins := state.ResolveVenue(spec.Venue, spec.Symbol)
		if ins == nil {
			report.Unknown = append(report.Unknown, spec.Venue+":"+spec.Symbol)
			continue
		}
		byInstrument[ins.ID] = append(byInstrument[ins.ID], spec)
	}
	sids := make([]int32, 0, len(byInstrument))
	for sid := range byInstrument {
		sids = append(sids, sid)
	}
	sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
	report.Instruments = len(sids)
	type pending struct {
		ins *Instrument
	}
	var writes []pending
	for _, sid := range sids {
		rows := byInstrument[sid]
		sort.SliceStable(rows, func(i, j int) bool { return rows[i].FromMS < rows[j].FromMS })
		stored, err := q.Queries.ListInstrumentVersions(ctx, sid)
		if err != nil {
			return report, err
		}
		if len(stored) == 0 {
			report.Unknown = append(report.Unknown, fmt.Sprintf("%s:%s (no stored version)", rows[0].Venue, rows[0].Symbol))
			continue
		}
		current := stored[len(stored)-1]
		timeline := append([]*Instrument(nil), stored...)
		for _, row := range rows {
			ver := row.FromMS * 1000
			if ver >= current.Ver {
				report.Rejected = append(report.Rejected, fmt.Sprintf("%s:%s from %s (%s): not before the current version %s",
					row.Venue, row.Symbol, time.UnixMilli(row.FromMS).UTC().Format(time.RFC3339), row.srcLine,
					time.UnixMicro(current.Ver).UTC().Format(time.RFC3339)))
				continue
			}
			base, same := timeline[0], (*Instrument)(nil)
			predecessor := false
			for _, v := range timeline {
				if v.Ver < ver {
					base, predecessor = v, true
				} else if v.Ver == ver {
					same = v
				}
			}
			next := base.Clone()
			row.Facts.apply(next)
			next.ID, next.Ver = sid, ver
			next.normalize()
			if same != nil && same.SameFacts(next) || same == nil && predecessor && base.SameFacts(next) {
				report.Unchanged++
				continue
			}
			if same != nil {
				report.Replaced++
				timeline = removeVersion(timeline, same)
			}
			timeline = append(timeline, next)
			sort.SliceStable(timeline, func(i, j int) bool { return timeline[i].Ver < timeline[j].Ver })
			writes = append(writes, pending{next})
			report.Written++
		}
	}
	if dryRun {
		return report, nil
	}
	for _, w := range writes {
		if err := q.insertRuleVersion(ctx, w.ins); err != nil {
			return report, err
		}
	}
	if q.isQuestDB() {
		for _, w := range writes {
			sid, want := w.ins.ID, time.UnixMicro(w.ins.Ver).UTC()
			err := waitForQuestTimestampVisible(ctx, q.Queries, `SELECT max(ts) FROM instrument_q WHERE sid = $1 AND ts = $2`,
				[]any{sid, want}, want, func() error {
					return fmt.Errorf("questdb rule version not visible before timeout: table=instrument_q sid=%d ts=%s", sid, want.Format(time.RFC3339))
				})
			if err != nil {
				return report, err
			}
		}
	}
	return report, nil
}

func removeVersion(list []*Instrument, drop *Instrument) []*Instrument {
	out := list[:0:0]
	for _, v := range list {
		if v != drop {
			out = append(out, v)
		}
	}
	return out
}

// pgInsertRuleVersionSQL stores a historical version in instrument_ver only (the current row of instrument is
// untouched); a version of the same time is replaced.
var pgInsertRuleVersionSQL = func() string {
	cols := strings.Split(strings.ReplaceAll(instrumentColumns, " ", ""), ",")
	set := make([]string, 0, len(cols)-2)
	for _, c := range cols[2:] {
		set = append(set, c+" = EXCLUDED."+c)
	}
	return `INSERT INTO instrument_ver (` + instrumentColumns + `) VALUES (` + instrumentParams + `)
ON CONFLICT (sid, ts) DO UPDATE SET ` + strings.Join(set, ", ") + `, is_deleted = false`
}()

func (q *CatalogQueries) insertRuleVersion(ctx context.Context, ins *Instrument) error {
	if q.isQuestDB() {
		return insertInstrumentQuest(ctx, q.db, ins, time.UnixMicro(ins.Ver).UTC(), false)
	}
	args, err := instrumentArgs(ins, ins.Ver)
	if err != nil {
		return err
	}
	_, err = q.db.Exec(ctx, pgInsertRuleVersionSQL, args...)
	return err
}
