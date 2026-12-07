package research

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"
)

type Assessment struct {
	SchemaVersion int            `json:"schema_version"`
	RunID         string         `json:"run_id"`
	Primary       string         `json:"primary_trial"`
	Fidelity      string         `json:"fidelity"`
	Outcome       string         `json:"outcome,omitempty"`
	Objective     string         `json:"objective"`
	Trials        []TrialMetrics `json:"trials"`
	Revalidation  []TrialMetrics `json:"revalidation"`
	Deviations    []string       `json:"deviations"`
	Witness       string         `json:"activity_witness,omitempty"`
	ReportSHA     string         `json:"report_sha256"`
}

type TrialMetrics struct {
	ID       string   `json:"id"`
	Phase    string   `json:"phase"`
	TaskID   int64    `json:"task_id"`
	Orders   int      `json:"trades"`
	UPI      *float64 `json:"upi"`
	UI       *float64 `json:"ui_pct"`
	Return   float64  `json:"return_pct"`
	Drawdown float64  `json:"max_drawdown_pct"`
	Sharpe   float64  `json:"sharpe"`
	Start    int64    `json:"start_ms"`
	End      int64    `json:"end_ms"`
	Pairs    []string `json:"pairs,omitempty"`
}

type ScreenMetrics struct {
	TrialMetrics
	Timeframe   string      `json:"timeframe"`
	Objective   *float64    `json:"objective_value"`
	WinnerShare *float64    `json:"largest_winner_share_of_net_pnl"`
	SegmentUPI  [4]*float64 `json:"segment_upi"`
}

type Audit struct {
	SchemaVersion int                   `json:"schema_version"`
	Trials        map[string]TrialAudit `json:"trials"`
	Revalidation  map[string]TrialAudit `json:"revalidation"`
	Prefixes      []PrefixAudit         `json:"prefix_checks"`
	Slippage      []SlippageAudit       `json:"slippage_checks"`
	Execution     *ExecutionEvidence    `json:"execution,omitempty"`
}

type SlippageAudit struct {
	Base          string          `json:"base"`
	Stress        string          `json:"stress"`
	BPS           [2]float64      `json:"slippage_bps"`
	MatchedPaths  bool            `json:"matched_order_paths"`
	MoreAdverse   int             `json:"more_adverse"`
	MoreFavorable int             `json:"more_favorable"`
	Unchanged     int             `json:"unchanged"`
	Entries       EntryComparison `json:"entry_comparison"`
}

type EntryComparison struct {
	MoreAdverse   int `json:"more_adverse"`
	MoreFavorable int `json:"more_favorable"`
	Unchanged     int `json:"unchanged"`
	Ambiguous     int `json:"ambiguous"`
	BaseOnly      int `json:"base_only"`
	StressOnly    int `json:"stress_only"`
	ChangedExits  int `json:"changed_exit_path"`
}

type Rating struct {
	SchemaVersion int      `json:"schema_version"`
	RunID         string   `json:"run_id"`
	Primary       string   `json:"primary_trial"`
	Grade         string   `json:"grade"`
	Confidence    string   `json:"confidence"`
	Flags         []string `json:"flags"`
	Risks         []string `json:"risk_flags"`
	Reasons       []string `json:"review_reasons"`
}

type CheckResult struct {
	Metrics    Assessment `json:"metrics"`
	Rating     Rating     `json:"rating"`
	Audit      Audit      `json:"audit"`
	Skipped    []string   `json:"skipped_checks"`
	experiment Experiment
	protocol   Protocol
}

func (r *Run) checkStageEvidence(stage string, state ProtocolState) error {
	switch stage {
	case "backtest":
		records, err := r.records("trials")
		if err != nil {
			return err
		}
		for _, rec := range records {
			if rec.Phase == "probe" && rec.Task.Status == taskDone && len(rec.Summary) > 0 {
				return nil
			}
		}
		if slices.Contains(state.Protocol.RequiredPhases, "probe") {
			return fmt.Errorf("backtest needs a completed probe")
		}
	case "optimize":
		_, _, _, err := r.completedMatrix(state)
		return err
	case "report":
		_, err := r.Check()
		if err != nil {
			return err
		}
		return r.checkMetricsRegistration()
	}
	return nil
}

func (r *Run) completedMatrix(state ProtocolState) (Experiment, []Trial, map[string]TrialRecord, error) {
	p := state.Protocol
	e, rows, err := r.matrix()
	if err != nil {
		return e, nil, nil, err
	}
	records, history, err := r.matrixRecords(rows)
	if err != nil {
		return e, nil, nil, err
	}
	if len(rows) != len(records) || len(rows) < p.TrialMin || len(rows)+len(history) > p.TrialMax {
		return e, nil, nil, fmt.Errorf("matrix evidence or trial budget differs from protocol")
	}
	seen := make(map[string]bool)
	var lastTask int64
	for i, row := range rows {
		rec := records[row.ID]
		if row.ID == "" || !reflect.DeepEqual(rec.Trial, row) || !reflect.DeepEqual(rec.Protocol, e.snapshot(row.Phase)) ||
			rec.Task.Status != taskDone || len(rec.Summary) == 0 || rec.TaskID <= lastTask {
			return e, nil, nil, fmt.Errorf("%s: matrix and completed task evidence disagree", row.ID)
		}
		if err := state.validateRecordedTrial(e, row, rows[:i]); err != nil {
			return e, nil, nil, fmt.Errorf("%s: %w", row.ID, err)
		}
		lastTask = rec.TaskID
		seen[row.Phase] = true
	}
	for _, phase := range p.RequiredPhases {
		if !seen[phase] {
			return e, nil, nil, fmt.Errorf("matrix requires %s evidence", phase)
		}
	}
	return e, rows, records, nil
}

func (r *Run) AuditRun(primary, fidelity string, source BarSource) (CheckResult, error) {
	return r.AuditRunContext(context.Background(), primary, fidelity, source)
}

func (r *Run) AuditRunContext(ctx context.Context, primary, fidelity string, source BarSource) (CheckResult, error) {
	var result CheckResult
	err := r.mutate(func() error {
		var err error
		result, err = r.assess(ctx, primary, fidelity, source)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.saveJSON("audit.json", result.Audit); err != nil {
			return err
		}
		if result.Audit.Execution != nil {
			if err := r.saveJSON("execution-evidence.json", result.Audit.Execution); err != nil {
				return err
			}
		}
		if err := r.saveJSON("suspicion.json", result.Rating); err != nil {
			return err
		}
		if err := r.save("report-evidence.md", []byte(renderAssessment(result))); err != nil {
			return err
		}
		return r.saveJSON("metrics.json", result.Metrics)
	})
	return result, err
}

func (r *Run) Check() (CheckResult, error) {
	var published Assessment
	if err := r.readJSON("metrics.json", &published); err != nil {
		return CheckResult{}, err
	}
	result, err := r.assess(context.Background(), published.Primary, published.Fidelity, nil)
	if err != nil {
		return result, err
	}
	if !reflect.DeepEqual(published, result.Metrics) {
		return result, fmt.Errorf("metrics differ from recomputed evidence")
	}
	for _, file := range []struct {
		name  string
		value any
	}{{"audit.json", result.Audit}, {"suspicion.json", result.Rating}, {"execution-evidence.json", result.Audit.Execution}} {
		if file.name == "execution-evidence.json" && result.Audit.Execution == nil {
			continue
		}
		var actual json.RawMessage
		if err := r.readJSON(file.name, &actual); err != nil {
			return result, err
		}
		expected, err := json.Marshal(file.value)
		if err != nil {
			return result, err
		}
		a, err := canonicalJSON(actual)
		b, _ := canonicalJSON(expected)
		if err != nil || a != b {
			return result, fmt.Errorf("%s differs from recomputed evidence", file.name)
		}
	}
	report, err := r.root.ReadFile("report-evidence.md")
	if err != nil || string(report) != renderAssessment(result) {
		return result, fmt.Errorf("report-evidence.md differs from recomputed evidence")
	}
	for _, row := range result.Audit.Prefixes {
		if row.Status != "match" {
			return result, fmt.Errorf("%s: prefix evidence is %s", row.Short, row.Status)
		}
	}
	if ev := result.Audit.Execution; ev != nil && (ev.OutsideWindow > 0 || ev.BeforeSignal > 0 || ev.OutsideRange > 0) {
		return result, fmt.Errorf("execution evidence shows a time or price range mismatch")
	}
	return result, nil
}

func (r *Run) assess(ctx context.Context, primary, fidelity string, source BarSource) (CheckResult, error) {
	var result CheckResult
	if err := ctx.Err(); err != nil {
		return result, err
	}
	state, err := r.Protocol()
	if err != nil {
		return result, err
	}
	p := state.Protocol
	if fidelity != "faithful" && fidelity != "adapted" {
		return result, fmt.Errorf("fidelity must be faithful or adapted")
	}
	stagesState, err := r.Stages()
	if err != nil {
		return result, err
	}
	for _, stage := range stages {
		status := stagesState.Stages[stage].Status
		if p.stageEnabled(stage) && status != "done" && !(stage == "report" && status == "running") {
			return result, fmt.Errorf("missing completed %s stage", stage)
		}
		if p.stageEnabled(stage) && stage != "report" && stage != "compile" {
			if err := r.requireFiles(stageEvidence(stage)); err != nil {
				return result, err
			}
		}
	}
	e, rows, records, err := r.completedMatrix(state)
	if err != nil {
		return result, err
	}
	sourceSHA, err := r.digest("source.md")
	if err != nil || sourceSHA != r.Manifest.SourceSHA {
		return result, fmt.Errorf("strategy source differs from manifest")
	}
	market, err := r.digest("workspace/data/markets.json")
	if err != nil || market != r.Manifest.MarketSHA {
		return result, fmt.Errorf("market snapshot differs from manifest")
	}
	base, err := r.digest("workspace/data/config.yml")
	if err != nil {
		return result, err
	}
	binary, err := r.digest("workspace/" + BinaryName())
	if errors.Is(err, os.ErrNotExist) {
		result.Skipped = append(result.Skipped, "workspace executable digest against file")
		if len(rows) > 0 {
			binary = records[rows[0].ID].BinarySHA
		}
	} else if err != nil {
		return result, err
	}
	report, err := r.root.ReadFile("report.md")
	if err != nil || len(bytes.TrimSpace(report)) == 0 {
		return result, fmt.Errorf("missing or empty report.md")
	}
	m := Assessment{2, r.Manifest.RunID, primary, fidelity, "", p.Objective, []TrialMetrics{}, []TrialMetrics{},
		slices.Clone(state.Deviations), "", digestBytes(report)}
	a := Audit{2, make(map[string]TrialAudit), make(map[string]TrialAudit), []PrefixAudit{}, []SlippageAudit{}, nil}
	observed := make(map[string]auditedTrial)
	paths := make(map[string]bool)
	for _, row := range rows {
		rec := records[row.ID]
		if !sameTrialInputs(rec, newTrialRecord(row, e.snapshot(row.Phase), binary, market, base, "")) {
			return result, fmt.Errorf("%s: submitted inputs or binary digest differ", row.ID)
		}
		if paths[rec.Task.Path] {
			return result, fmt.Errorf("%s: trials must reference distinct engine reports", row.ID)
		}
		paths[rec.Task.Path] = true
		t, err := r.auditTrial(rec, p)
		if err != nil {
			return result, err
		}
		a.Trials[row.ID], observed[row.ID] = t.audit, t
		m.Trials = append(m.Trials, trialMetrics(rec, t.detail))
		if row.Phase == "holdout" && row.ID != primary {
			return result, fmt.Errorf("primary trial must be the frozen holdout")
		}
	}
	main, found := observed[primary]
	if !found && (len(rows) > 0 || primary != "") {
		return result, fmt.Errorf("unknown primary trial %q", primary)
	}
	hasHoldout := records[primary].Phase == "holdout"
	if hasHoldout {
		for _, row := range rows {
			switch row.Phase {
			case "prefix":
				a.Prefixes = append(a.Prefixes, comparePrefix(p, row.ID, primary, observed[row.ID], main))
			case "stress":
				comparison := compareSlippage(primary, row.ID, main, observed[row.ID])
				if comparison.BPS[1] <= comparison.BPS[0] {
					return result, fmt.Errorf("%s: effective stress slippage did not increase", row.ID)
				}
				a.Slippage = append(a.Slippage, comparison)
			}
		}
		ev, err := r.execution(ctx, records[primary], main, source)
		if err != nil {
			return result, err
		}
		a.Execution = ev
		if source == nil {
			result.Skipped = append(result.Skipped, "query source bars independently for execution evidence")
		}
	} else {
		m.Deviations = append(m.Deviations, "no_holdout")
		result.Skipped = append(result.Skipped, "holdout execution price and prefix checks without a holdout")
	}
	if _, err := r.root.Stat("revalidation/plan.json"); err == nil {
		extra, frozenSHA, err := r.revalidationRows(e, binary, market, base)
		if err != nil {
			return result, err
		}
		recs, err := r.records("revalidation/trials")
		if err != nil {
			return result, err
		}
		for _, row := range extra {
			rec, ok := recs[row.ID]
			if !ok {
				continue
			}
			delete(recs, row.ID)
			if !sameTrialInputs(rec, newTrialRecord(row, e.snapshot(row.Phase), binary, market, base, frozenSHA)) ||
				rec.TaskID <= records[primary].TaskID || paths[rec.Task.Path] {
				return result, fmt.Errorf("%s: invalid frozen revalidation evidence", row.ID)
			}
			if rec.Task.Status != taskDone {
				continue
			}
			paths[rec.Task.Path] = true
			t, err := r.auditTrial(rec, p)
			if err != nil {
				return result, err
			}
			a.Revalidation[row.ID] = t.audit
			m.Revalidation = append(m.Revalidation, trialMetrics(rec, t.detail))
		}
		if len(recs) != 0 {
			return result, fmt.Errorf("revalidation evidence contains unplanned trials")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return result, err
	}
	if hasHoldout && main.detail.Orders == 0 {
		if main.detail.UPI != nil || !flatEquity(main.detail.Marks) || slices.ContainsFunc(main.events, func(e signalEvent) bool { return e.Kind == "fill" }) {
			return result, fmt.Errorf("zero-trade holdout has fills or non-flat equity")
		}
		for _, trial := range append(slices.Clone(m.Trials), m.Revalidation...) {
			if trial.Orders > 0 && (trial.ID == e.FrozenTrial || m.Witness == "") &&
				!slices.Contains([]string{"prefix", "stress"}, trial.Phase) {
				m.Witness = trial.ID
			}
		}
		if m.Witness == "" {
			return result, fmt.Errorf("zero-trade holdout requires a separate audited trading window")
		}
		m.Outcome = "no_trade_holdout"
	}
	rating := grade(p, e, m, a, main, records)
	result.Metrics, result.Rating, result.Audit = m, rating, a
	result.experiment, result.protocol = e, p
	return result, nil
}

func trialMetrics(r TrialRecord, d EngineMetrics) TrialMetrics {
	return TrialMetrics{r.ID, r.Phase, r.TaskID, d.Orders, d.UPI, d.UI, d.Return, d.Drawdown, d.Sharpe, d.Start, d.End, stringsIn(r.Config["pairs"])}
}

func compareSlippage(baseID, stressID string, base, stress auditedTrial) SlippageAudit {
	s := SlippageAudit{Base: baseID, Stress: stressID, BPS: [2]float64{base.audit.Slippage, stress.audit.Slippage}}
	type entryKey [5]string
	type exitKey [2]string
	cell := func(t auditedTrial, row []string, name string) string {
		if i, ok := t.columns[name]; ok {
			return row[i]
		}
		return ""
	}
	entry := func(t auditedTrial, row []string) entryKey {
		return entryKey{cell(t, row, "symbol"), cell(t, row, "timeframe"), cell(t, row, "direction"), cell(t, row, "entAt"), cell(t, row, "entTag")}
	}
	exit := func(t auditedTrial, row []string) exitKey {
		return exitKey{cell(t, row, "exitAt"), cell(t, row, "exitTag")}
	}
	count := func(a, b []string, side string, into *EntryComparison) {
		before, after := parseNumber(cell(base, a, side+"Price")), parseNumber(cell(stress, b, side+"Price"))
		switch {
		case near(before, after, 1e-8):
			into.Unchanged++
		case (after > before) == ((side == "ent") == (cell(base, a, "direction") == "long")):
			into.MoreAdverse++
		default:
			into.MoreFavorable++
		}
	}
	s.MatchedPaths = slices.EqualFunc(base.orders, stress.orders, func(a, b []string) bool {
		return entry(base, a) == entry(stress, b) && exit(base, a) == exit(stress, b)
	})
	if s.MatchedPaths {
		var counts EntryComparison
		for i, a := range base.orders {
			b := stress.orders[i]
			count(a, b, "ent", &counts)
			if cell(base, a, "exitTag") != "bot_stop" {
				count(a, b, "exit", &counts)
			}
		}
		s.MoreAdverse, s.MoreFavorable, s.Unchanged = counts.MoreAdverse, counts.MoreFavorable, counts.Unchanged
	}
	old, next := make(map[entryKey][][]string), make(map[entryKey][][]string)
	for _, row := range base.orders {
		key := entry(base, row)
		old[key] = append(old[key], row)
	}
	for _, row := range stress.orders {
		key := entry(stress, row)
		next[key] = append(next[key], row)
	}
	for key, a := range old {
		b := next[key]
		delete(next, key)
		switch {
		case len(b) == 0:
			s.Entries.BaseOnly += len(a)
		case len(a) != 1 || len(b) != 1:
			s.Entries.Ambiguous++
		default:
			count(a[0], b[0], "ent", &s.Entries)
			if exit(base, a[0]) != exit(stress, b[0]) {
				s.Entries.ChangedExits++
			}
		}
	}
	for _, b := range next {
		s.Entries.StressOnly += len(b)
	}
	return s
}

func (r *Run) RegisterMetrics() (CheckResult, error) {
	var result CheckResult
	err := r.mutate(func() error {
		var err error
		result, err = r.Check()
		if err != nil {
			return err
		}
		return r.saveJSON("metrics-registration.json", struct {
			Metrics Assessment `json:"metrics"`
			Rating  Rating     `json:"rating"`
		}{result.Metrics, result.Rating})
	})
	return result, err
}

func (r *Run) checkMetricsRegistration() error {
	var entry struct {
		Metrics Assessment `json:"metrics"`
		Rating  Rating     `json:"rating"`
	}
	var metrics Assessment
	var rating Rating
	if err := r.readJSON("metrics-registration.json", &entry); err != nil {
		return err
	}
	if err := r.readJSON("metrics.json", &metrics); err != nil {
		return err
	}
	if err := r.readJSON("suspicion.json", &rating); err != nil {
		return err
	}
	if !reflect.DeepEqual(metrics, entry.Metrics) || !reflect.DeepEqual(rating, entry.Rating) {
		return fmt.Errorf("register current metrics and rating before completing report")
	}
	return nil
}

func (r *Run) ScreenSummary() ([]ScreenMetrics, error) {
	state, err := r.Protocol()
	if err != nil {
		return nil, err
	}
	records, err := r.records("trials")
	if err != nil {
		return nil, err
	}
	result := []ScreenMetrics{}
	for _, id := range slices.Sorted(maps.Keys(records)) {
		rec := records[id]
		if rec.Phase != "screen" || len(rec.Summary) == 0 {
			continue
		}
		t, err := r.auditTrial(rec, state.Protocol)
		if err != nil {
			return nil, err
		}
		tf, _ := rec.timeframe()
		row := ScreenMetrics{
			TrialMetrics: trialMetrics(rec, t.detail), Timeframe: tf,
			Objective: metric(t.detail, state.Protocol.Objective), WinnerShare: t.audit.WinnerShare,
		}
		for i := range row.SegmentUPI {
			start := t.detail.Start + int64(i)*(t.detail.End-t.detail.Start)/4
			end := t.detail.Start + int64(i+1)*(t.detail.End-t.detail.Start)/4
			marks := t.detail.Marks
			first, _ := slices.BinarySearchFunc(marks, start, compareMarkTime)
			last, _ := slices.BinarySearchFunc(marks, end+1, compareMarkTime)
			if first < last {
				_, row.SegmentUPI[i], _ = equityMetrics(marks[first:last], t.detail.Liquidated, 0)
			}
		}
		result = append(result, row)
	}
	return result, nil
}

func compareMarkTime(mark [2]float64, at int64) int {
	switch {
	case mark[0] < float64(at):
		return -1
	case mark[0] > float64(at):
		return 1
	default:
		return 0
	}
}

type RegisteredMetrics struct {
	Metrics Assessment `json:"metrics"`
	Rating  Rating     `json:"rating"`
}

func (r *Run) RegisteredMetrics() (RegisteredMetrics, error) {
	var entry RegisteredMetrics
	if err := r.checkMetricsRegistration(); err != nil {
		return entry, err
	}
	err := r.readJSON("metrics-registration.json", &entry)
	return entry, err
}

func renderAssessment(result CheckResult) string {
	m := result.Metrics
	var b strings.Builder
	for _, row := range m.Trials {
		if row.ID == m.Primary && row.Phase == "holdout" {
			renderHoldoutEvidence(&b, result, row)
			break
		}
	}
	if b.Len() == 0 {
		b.WriteString("# 回测试验证据\n")
	}
	fmt.Fprintf(&b, "\n## 试验与评级\n\nRun %s · 主试验 %s · %s · 评级 %s（置信度 %s）\n\n", m.RunID, m.Primary, m.Objective, result.Rating.Grade, result.Rating.Confidence)
	b.WriteString("| 试验 | 阶段 | 日权益 UPI | 收益 | 最大回撤 | 交易数 |\n|---|---|---:|---:|---:|---:|\n")
	for _, row := range append(slices.Clone(m.Trials), m.Revalidation...) {
		fmt.Fprintf(&b, "| %s | %s | %s | %.3f%% | %.3f%% | %d |\n", row.ID, row.Phase, printMetric(row.UPI), row.Return, row.Drawdown, row.Orders)
	}
	for _, row := range result.Audit.Slippage {
		fmt.Fprintf(&b, "\n成本 %s · %g → %g bps · %d 不利，%d 有利\n", row.Stress, row.BPS[0], row.BPS[1], row.MoreAdverse, row.MoreFavorable)
		if !row.MatchedPaths {
			e := row.Entries
			fmt.Fprintf(&b, "订单路径变化。入场对照 %d 不利，%d 有利，%d 不变，%d 处出场路径改变，基准独有 %d 笔，压力独有 %d 笔，%d 组无法唯一匹配。\n",
				e.MoreAdverse, e.MoreFavorable, e.Unchanged, e.ChangedExits, e.BaseOnly, e.StressOnly, e.Ambiguous)
		}
	}
	if m.Witness != "" {
		fmt.Fprintf(&b, "\n零成交留出触发证据 · %s\n", m.Witness)
	}
	fmt.Fprintf(&b, "\n偏离 · %s\n旗标 · %s\n置信度依据 · %s\n", strings.Join(m.Deviations, ", "), strings.Join(result.Rating.Flags, ", "), strings.Join(result.Rating.Reasons, ", "))
	return b.String()
}

func printMetric(v *float64) string {
	if v == nil {
		return "—"
	}
	return fmt.Sprintf("%.3f", *v)
}

func hasMonths(start, end int64, n int) bool {
	d := time.UnixMilli(start).UTC()
	target := time.Date(d.Year(), d.Month()+time.Month(n), 1, d.Hour(), d.Minute(), d.Second(), d.Nanosecond(), time.UTC)
	last := target.AddDate(0, 1, -1).Day()
	return end >= target.AddDate(0, 0, min(d.Day(), last)-1).UnixMilli()
}
