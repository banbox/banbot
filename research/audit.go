package research

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/pkg/stats"
	"gopkg.in/yaml.v3"
)

const dayMS int64 = 86400000

type EngineMetrics struct {
	UPI         *float64     `json:"ulcerPerformanceIndex"`
	UI          *float64     `json:"ulcerIndex"`
	UlcerFrom   string       `json:"ulcerSource"`
	Orders      int          `json:"orderNum"`
	Return      float64      `json:"totProfitPct"`
	Drawdown    float64      `json:"showDrawDownPct"`
	Fee         float64      `json:"totFee"`
	Profit      float64      `json:"totProfit"`
	Sharpe      float64      `json:"sharpeRatio"`
	Steady      *float64     `json:"steadyScore"`
	Start       int64        `json:"startMS"`
	End         int64        `json:"endMS"`
	Marks       [][2]float64 `json:"dailyEquity"`
	Liquidated  bool         `json:"liquidated"`
	GapExits    int          `json:"gapExits"`
	DelistExits int          `json:"delistExits"`
}

type TrialAudit struct {
	Orders           int               `json:"orders"`
	UPI              *float64          `json:"recomputed_upi"`
	UI               *float64          `json:"recomputed_ui_pct"`
	Flags            []string          `json:"flags"`
	DetailSHA        string            `json:"detail_sha256"`
	ConfigSHA        string            `json:"config_sha256"`
	OrdersSHA        string            `json:"orders_sha256"`
	SignalsSHA       string            `json:"signals_sha256"`
	VisibilitySHA    map[string]string `json:"visibility_sha256,omitempty"`
	WinnerShare      *float64          `json:"largest_winner_share_of_net_pnl"`
	GrossWinnerShare *float64          `json:"largest_winner_share"`
	TopFiveShare     *float64          `json:"top5_winner_share"`
	BestDayShare     *float64          `json:"best_utc_day_share"`
	ClosedDays       int               `json:"days_with_closed_orders"`
	FeeMismatches    int               `json:"fee_mismatches"`
	TerminalFills    int               `json:"terminal_fills"`
	ExitTags         []string          `json:"engine_exit_tags"`
	NetClosed        float64           `json:"net_closed_pnl"`
	LargestWinner    float64           `json:"largest_winner_pnl"`
	NetWithoutWinner float64           `json:"closed_pnl_excluding_largest_winner"`
	Commissions      float64           `json:"commissions"`
	Funding          float64           `json:"funding"`
	Slippage         float64           `json:"as_run_slippage_bps"`
}

type auditedTrial struct {
	detail    EngineMetrics
	audit     TrialAudit
	orders    [][]string
	columns   map[string]int
	events    []signalEvent
	latencyMS int64
}

func equityMetrics(marks [][2]float64, liquidated bool, elapsed int64) (*float64, *float64, error) {
	if len(marks) < 2 || marks[0][1] <= 0 {
		return nil, nil, fmt.Errorf("daily equity needs a positive initial NAV and a terminal mark")
	}
	values := make([]float64, len(marks))
	for i, mark := range marks {
		if !stats.IsFinite(mark[0]) || !stats.IsFinite(mark[1]) || mark[1] < 0 || (mark[1] == 0 && !liquidated) ||
			(i > 0 && marks[i-1][0] >= mark[0]) {
			return nil, nil, fmt.Errorf("invalid or non-increasing daily equity")
		}
		values[i] = mark[1]
	}
	if elapsed == 0 {
		elapsed = int64(marks[len(marks)-1][0] - marks[0][0])
	}
	var acc stats.UlcerAccumulator
	if liquidated {
		acc.AllowZero()
	}
	for _, val := range values {
		acc.Add(val)
	}
	return acc.Performance(float64(elapsed)/(float64(dayMS)*stats.UlcerYearDays), 0)
}

func near(a, b, absolute float64) bool {
	return stats.IsFinite(a) && stats.IsFinite(b) && math.Abs(a-b) <= max(absolute, 1e-8*max(math.Abs(a), math.Abs(b)))
}

func optionalNear(a, b *float64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return near(*a, *b, 1e-7)
}

func (r *Run) evidenceFile(file string) ([]byte, error) {
	data, err := r.root.ReadFile(file)
	if !errors.Is(err, os.ErrNotExist) {
		return data, err
	}
	stream, err := r.root.Open(file + ".gz")
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	gz, err := gzip.NewReader(stream)
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	return io.ReadAll(gz)
}

// asRunConfig is the effective engine config recorded beside a backtest report.
type asRunConfig struct {
	Timezone string           `yaml:"display_timezone"`
	Latency  float64          `yaml:"bt_net_cost"`
	BPS      float64          `yaml:"bt_slippage_bps"`
	Pairs    []string         `yaml:"pairs"`
	Policies []map[string]any `yaml:"run_policy"`
}

// orderTally is the pure aggregate of one trial's order rows.
type orderTally struct {
	daily          map[int64]float64
	tags           map[string]bool
	winners        []float64
	gross          float64
	feesUnverified bool
}

// auditTrial replays the submitted inputs against the engine's as-run evidence:
// task evidence -> detail/summary -> as-run config -> orders -> concentration/flags -> signals.
func (r *Run) auditTrial(rec TrialRecord, p Protocol) (auditedTrial, error) {
	var result auditedTrial
	w, err := r.checkTaskEvidence(rec)
	if err != nil {
		return result, err
	}
	dir := "workspace/data/backtest/" + rec.Task.Path + "/"
	raw, err := r.loadEngineDetail(rec, dir, w, &result)
	if err != nil {
		return result, err
	}
	d := result.detail
	cfg, configRaw, err := r.checkAsRunConfig(rec, dir)
	if err != nil {
		return result, err
	}
	ordersRaw, err := r.loadOrderRows(rec, dir, &result)
	if err != nil {
		return result, err
	}
	audit := TrialAudit{Orders: len(result.orders), DetailSHA: digestBytes(raw), ConfigSHA: digestBytes(configRaw),
		OrdersSHA: digestBytes(ordersRaw), Flags: []string{}, Slippage: cfg.BPS}
	var snapshot struct {
		Markets map[string]struct {
			Maker *float64 `json:"maker"`
			Taker *float64 `json:"taker"`
		} `json:"markets"`
	}
	if err := r.readJSON("workspace/data/markets.json", &snapshot); err != nil {
		return result, err
	}
	tally, err := tallyOrders(rec.ID, result, w, cfg.Latency, snapshot.Markets, &audit)
	if err != nil {
		return result, err
	}
	if !near(audit.Commissions+audit.Funding, d.Fee, .001) || (d.Orders > 0 && !near(audit.NetClosed, d.Profit, .001)) {
		return result, fmt.Errorf("%s: costs or closed profit do not reconcile", rec.ID)
	}
	applyConcentration(&audit, tally)
	audit.Flags = append(audit.Flags, costFlags(audit, tally, cfg, d, len(result.orders))...)
	if err := reconcileEquity(rec.ID, &audit, d, w); err != nil {
		return result, err
	}
	audit.Flags = append(audit.Flags, qualityFlags(audit, d, p)...)
	result.events, audit.SignalsSHA, audit.VisibilitySHA, err = r.readSignals(dir, rec, w)
	if err != nil {
		return result, err
	}
	result.audit = audit
	result.latencyMS = int64(cfg.Latency * 1000)
	return result, nil
}

// checkTaskEvidence validates the finished task and returns the submitted window.
func (r *Run) checkTaskEvidence(rec TrialRecord) (span, error) {
	t := rec.Task
	if rec.TaskID <= 0 || t.ID != rec.TaskID || t.Status != taskDone || !t.Terminal ||
		!reportPath.MatchString(t.Path) || len(rec.Summary) == 0 {
		return span{}, fmt.Errorf("%s: no completed task evidence", rec.ID)
	}
	w, err := rec.window()
	tf, tfErr := rec.timeframe()
	if err != nil || tfErr != nil || w != (span{t.Start, t.End}) || t.Periods != tf {
		return span{}, fmt.Errorf("%s: task window or timeframe differs from submitted inputs", rec.ID)
	}
	return w, nil
}

// loadEngineDetail reads detail.json into result.detail and checks it against the stored summary.
func (r *Run) loadEngineDetail(rec TrialRecord, dir string, w span, result *auditedTrial) ([]byte, error) {
	raw, err := r.root.ReadFile(dir + "detail.json")
	if err != nil {
		return nil, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	for _, name := range []string{"dailyEquity", "orderNum", "totProfitPct", "showDrawDownPct", "totFee", "totProfit", "sharpeRatio", "startMS", "endMS"} {
		if len(fields[name]) == 0 || string(fields[name]) == "null" {
			return nil, fmt.Errorf("%s: missing engine detail field %s", rec.ID, name)
		}
	}
	if err := json.Unmarshal(raw, &result.detail); err != nil {
		return nil, err
	}
	d := result.detail
	if d.Start != w.start || d.End != w.end || (d.UPI != nil && d.UlcerFrom != "daily_equity") {
		return nil, fmt.Errorf("%s: report interval or UPI source differs", rec.ID)
	}
	var summary struct {
		Source struct {
			TaskID  int64  `json:"task_id"`
			Version string `json:"version"`
		} `json:"source"`
		Data struct {
			Detail EngineMetrics `json:"detail"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Summary, &summary); err != nil {
		return nil, err
	}
	if summary.Source.TaskID != rec.TaskID || summary.Source.Version != r.Manifest.Version || !reflect.DeepEqual(summary.Data.Detail, d) {
		return nil, fmt.Errorf("%s: engine summary differs from raw detail", rec.ID)
	}
	if d.Steady == nil {
		result.detail.Steady = steadyFromMarks(d)
	}
	return raw, nil
}

// steadyFromMarks is the Steady score of a report written before the engine reported it: the daily equity marks
// with the reported maximum drawdown. nil when the marks are too few.
func steadyFromMarks(d EngineMetrics) *float64 {
	values := make([]float64, len(d.Marks))
	for i, mark := range d.Marks {
		values[i] = mark[1]
	}
	score, ok := stats.CalcSteadyScoreWith(values, min(max(d.Drawdown, 0), 100)/100)
	if !ok {
		return nil
	}
	return &score
}

// checkAsRunConfig verifies the as-run config.yml honours the submitted overrides.
func (r *Run) checkAsRunConfig(rec TrialRecord, dir string) (asRunConfig, []byte, error) {
	var cfg asRunConfig
	configRaw, err := r.root.ReadFile(dir + "config.yml")
	if err != nil {
		return cfg, nil, err
	}
	if err := yaml.Unmarshal(configRaw, &cfg); err != nil {
		return cfg, nil, err
	}
	baseRaw, err := r.root.ReadFile("workspace/data/config.yml")
	if err != nil {
		return cfg, nil, err
	}
	var base struct {
		BPS float64 `yaml:"bt_slippage_bps"`
	}
	if err := yaml.Unmarshal(baseRaw, &base); err != nil {
		return cfg, nil, err
	}
	bps := base.BPS
	if override, ok := rec.Config["bt_slippage_bps"].(float64); ok {
		bps = override
	}
	wantPairs := stringsIn(rec.Config["pairs"])
	if cfg.Timezone != "UTC" || !near(cfg.BPS, bps, 1e-7) ||
		(len(wantPairs) > 0 && !slices.Equal(sortedStrings(wantPairs), sortedStrings(cfg.Pairs))) {
		return cfg, nil, fmt.Errorf("%s: as-run timezone, slippage or pairs differ from submitted inputs", rec.ID)
	}
	expectedPolicies, err := policies(rec.Config)
	if err != nil {
		return cfg, nil, err
	}
	if len(expectedPolicies) != len(cfg.Policies) {
		return cfg, nil, fmt.Errorf("%s: as-run policy count differs from submitted inputs", rec.ID)
	}
	for i, policy := range expectedPolicies {
		for _, field := range []string{"name", "run_timeframes", "params", "pair_params"} {
			want, found := policy[field]
			if found && !configIncludes(cfg.Policies[i][field], want) {
				return cfg, nil, fmt.Errorf("%s: as-run policy %d field %s differs from submitted inputs", rec.ID, i+1, field)
			}
		}
	}
	return cfg, configRaw, nil
}

// loadOrderRows parses orders.csv into result.columns/orders and checks the count against the detail.
func (r *Run) loadOrderRows(rec TrialRecord, dir string, result *auditedTrial) ([]byte, error) {
	ordersRaw, err := r.evidenceFile(dir + "orders.csv")
	if err != nil {
		return nil, err
	}
	c := csv.NewReader(bytes.NewReader(ordersRaw))
	c.ReuseRecord = false
	rows, err := c.ReadAll()
	if err != nil || len(rows) == 0 {
		return nil, fmt.Errorf("%s: invalid order CSV", rec.ID)
	}
	result.columns, result.orders = make(map[string]int), rows[1:]
	for i, key := range rows[0] {
		result.columns[key] = i
	}
	for _, col := range []string{"symbol", "entAt", "exitAt", "exitTag", "entPrice", "exitPrice", "entAmount", "exitAmount", "entFee", "exitFee", "funding", "profit"} {
		if _, ok := result.columns[col]; !ok {
			return nil, fmt.Errorf("%s: missing order field %s", rec.ID, col)
		}
	}
	if len(result.orders) != result.detail.Orders {
		return nil, fmt.Errorf("%s: order count differs from engine detail", rec.ID)
	}
	return ordersRaw, nil
}

// tallyOrders validates every order row and accumulates costs/profit into audit and the returned tally.
func tallyOrders(id string, result auditedTrial, w span, latency float64, markets map[string]struct {
	Maker *float64 `json:"maker"`
	Taker *float64 `json:"taker"`
}, audit *TrialAudit) (*orderTally, error) {
	tally := &orderTally{daily: make(map[int64]float64), tags: make(map[string]bool)}
	for _, row := range result.orders {
		cell := func(key string) string { return row[result.columns[key]] }
		ent, err := timestamp(cell("entAt"))
		exit, exitErr := timestamp(cell("exitAt"))
		terminal := cell("exitTag") == "bot_stop" && exit >= w.end && exit <= w.end+int64(latency*1000)
		if err != nil || exitErr != nil || ent < w.start || ent >= w.end || exit < ent || (exit > w.end && !terminal) {
			return nil, fmt.Errorf("%s: invalid order execution time", id)
		}
		tally.tags[cell("exitTag")] = true
		if terminal {
			audit.TerminalFills++
		}
		for _, key := range []string{"entPrice", "exitPrice", "entAmount", "exitAmount", "entFee", "exitFee", "funding", "profit"} {
			n, err := strconv.ParseFloat(cell(key), 64)
			if err != nil || !stats.IsFinite(n) {
				return nil, fmt.Errorf("%s: invalid %s", id, key)
			}
			switch key {
			case "entFee", "exitFee":
				audit.Commissions += n
			case "funding":
				audit.Funding += n
			case "profit":
				audit.NetClosed += n
				audit.LargestWinner = max(audit.LargestWinner, n)
				tally.daily[time.UnixMilli(exit).UTC().Truncate(24*time.Hour).UnixMilli()] += n
				if n > 0 {
					tally.winners = append(tally.winners, n)
					tally.gross += n
				}
			default:
				if n <= 0 {
					return nil, fmt.Errorf("%s: nonpositive %s", id, key)
				}
			}
		}
		market := markets[cell("symbol")]
		if market.Maker == nil || market.Taker == nil {
			tally.feesUnverified = true
			continue
		}
		for _, side := range []string{"ent", "exit"} {
			notional := parseNumber(cell(side+"Price")) * parseNumber(cell(side+"Amount"))
			fee := parseNumber(cell(side + "Fee"))
			if !near(fee, notional*(*market.Maker), .00005) && !near(fee, notional*(*market.Taker), .00005) {
				audit.FeeMismatches++
			}
		}
	}
	return tally, nil
}

// applyConcentration derives the winner/day concentration shares from the tally.
func applyConcentration(audit *TrialAudit, tally *orderTally) {
	if audit.NetClosed > 0 {
		share := audit.LargestWinner / audit.NetClosed
		audit.WinnerShare = &share
	}
	audit.NetWithoutWinner = audit.NetClosed - audit.LargestWinner
	audit.ClosedDays = len(tally.daily)
	audit.ExitTags = slices.Sorted(maps.Keys(tally.tags))
	if tally.gross > 0 {
		slices.SortFunc(tally.winners, func(a, b float64) int { return cmp.Compare(b, a) })
		var top float64
		for _, value := range tally.winners[:min(5, len(tally.winners))] {
			top += value
		}
		single, five := audit.LargestWinner/tally.gross, top/tally.gross
		audit.GrossWinnerShare, audit.TopFiveShare = &single, &five
	}
	var positiveDays, bestDay float64
	for _, day := range slices.Sorted(maps.Keys(tally.daily)) {
		pnl := tally.daily[day]
		positiveDays += max(0, pnl)
		bestDay = max(bestDay, pnl)
	}
	if positiveDays > 0 {
		share := bestDay / positiveDays
		audit.BestDayShare = &share
	}
}

// costFlags lists the cost/fee/engine-state flags in their reporting order.
func costFlags(audit TrialAudit, tally *orderTally, cfg asRunConfig, d EngineMetrics, orders int) []string {
	var flags []string
	for _, check := range []struct {
		flag string
		on   bool
	}{
		{"fee_snapshot_unverified", tally.feesUnverified},
		{"fees_differ_from_frozen_maker_and_taker_rates", audit.FeeMismatches > 0},
		{"nonpositive_total_commissions", orders > 0 && audit.Commissions <= 0},
		{"zero_configured_slippage", cfg.BPS <= 0},
		{"gap_or_delist_exits", d.GapExits+d.DelistExits > 0},
		{"account_liquidated", d.Liquidated},
	} {
		if check.on {
			flags = append(flags, check.flag)
		}
	}
	return flags
}

// reconcileEquity recomputes UI/UPI from the daily marks and must match the engine's numbers.
func reconcileEquity(id string, audit *TrialAudit, d EngineMetrics, w span) error {
	var err error
	audit.UI, audit.UPI, err = equityMetrics(d.Marks, d.Liquidated, 0)
	if err != nil {
		return err
	}
	if optionalNear(audit.UI, d.UI) && !optionalNear(audit.UPI, d.UPI) && repeatedTerminalMark(d) {
		_, audit.UPI, err = equityMetrics(d.Marks, d.Liquidated, w.end-w.start)
		audit.Flags = append(audit.Flags, "annualization_reconciled_to_window")
	}
	if err != nil || !optionalNear(audit.UI, d.UI) || !optionalNear(audit.UPI, d.UPI) {
		return fmt.Errorf("%s: daily equity UI/UPI recomputation differs", id)
	}
	return nil
}

// qualityFlags lists the protocol-threshold flags.
func qualityFlags(audit TrialAudit, d EngineMetrics, p Protocol) []string {
	var flags []string
	if d.UPI == nil {
		flags = append(flags, "upi_undefined")
	}
	if d.Orders < p.Rating.MinTrades {
		flags = append(flags, "low_trade_count")
	}
	if audit.WinnerShare != nil && *audit.WinnerShare > p.Rating.WinnerShare {
		flags = append(flags, "single_trade_concentration")
	}
	return flags
}

// Effective engine configs can include defaults beyond the submitted overrides.
func configIncludes(actual, expected any) bool {
	switch want := expected.(type) {
	case map[string]any:
		got, ok := actual.(map[string]any)
		if !ok {
			return false
		}
		for key, value := range want {
			candidate, found := got[key]
			if !found || !configIncludes(candidate, value) {
				return false
			}
		}
		return true
	case float64:
		switch got := actual.(type) {
		case int:
			return float64(got) == want
		case float64:
			return got == want
		}
	}
	return reflect.DeepEqual(actual, expected)
}

func sortedStrings(in []string) []string {
	out := slices.Clone(in)
	slices.Sort(out)
	return out
}

func repeatedTerminalMark(d EngineMetrics) bool {
	n := len(d.Marks)
	return n >= 3 && d.Marks[0][0] == float64(d.Start) && d.Marks[n-2][0] == float64(d.End) &&
		d.Marks[n-1] == [2]float64{float64(d.End + dayMS), d.Marks[n-2][1]}
}

func metric(d EngineMetrics, name string) *float64 {
	switch strings.ToLower(name) {
	case "sharpe":
		return &d.Sharpe
	case "return":
		return &d.Return
	case "upi":
		return d.UPI
	default:
		return d.Steady
	}
}
