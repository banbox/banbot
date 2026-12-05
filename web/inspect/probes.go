package inspect

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"time"
)

type executionProbeStatus struct {
	Health struct {
		Market         struct{ State string } `json:"market"`
		Reconciliation struct{ State string } `json:"reconciliation"`
	} `json:"health"`
	RiskFrozen   *bool           `json:"risk_frozen"`
	LastLossStop json.RawMessage `json:"last_loss_stop"`
	StrategyJobs *[]struct {
		State         string `json:"state"`
		LastBarMS     int64  `json:"last_bar_ms"`
		ExpectedBarMS int64  `json:"expected_bar_ms"`
	} `json:"strategy_jobs"`
	Orders *[]struct {
		State        string `json:"state"`
		ObservedAtMS int64  `json:"observed_at_ms"`
	} `json:"orders"`
}

func (t target) collect(ctx context.Context, at time.Time, orderAge time.Duration, diskMinFreePercent float64) Report {
	report := Report{Node: t.ID, Account: t.Account, SnapshotAt: at}
	var status executionProbeStatus
	if err := t.get(ctx, "/api/bot/exec_status", nil, &status); err != nil {
		report.add("node_unreachable", 1, false)
		for _, code := range []string{"market_stale", "strategy_stalled", "reconciliation", "circuit_breaker", "order_pending", "audit_dropped", "log_unhealthy"} {
			report.add(code, 1, true)
		}
		if len(t.Series) > 0 {
			report.add("data_gap", len(t.Series), true)
		}
	} else {
		status.check(&report, at.UnixMilli(), orderAge)
		t.checkAudit(ctx, &report)
		t.checkLog(ctx, &report)
		t.checkSeries(ctx, &report, at)
	}
	if t.DiskPath != "" {
		free, err := diskFreePercent(t.DiskPath)
		switch {
		case err != nil:
			report.add("disk_low", 1, true)
		case free < diskMinFreePercent:
			report.add("disk_low", 1, false)
		}
	}
	return report
}

func (s executionProbeStatus) check(report *Report, nowMS int64, orderAge time.Duration) {
	switch s.Health.Market.State {
	case "stalled":
		report.add("market_stale", 1, false)
	case "normal":
	default:
		report.add("market_stale", 1, true)
	}

	stalled, unknown := 0, 0
	if s.StrategyJobs == nil {
		unknown = 1
	} else {
		for _, job := range *s.StrategyJobs {
			switch {
			case job.LastBarMS <= 0 || job.LastBarMS > nowMS || job.ExpectedBarMS <= job.LastBarMS:
				unknown++
			case job.State == "stalled" && nowMS >= job.ExpectedBarMS:
				stalled++
			case job.State != "normal":
				unknown++
			}
		}
	}
	addProbeCounts(report, "strategy_stalled", stalled, unknown)

	reconciliation := s.Health.Reconciliation.State
	switch {
	case reconciliation == "error" || reconciliation == "stalled" || (s.RiskFrozen != nil && *s.RiskFrozen):
		report.add("reconciliation", 1, false)
	case reconciliation != "normal" || s.RiskFrozen == nil:
		report.add("reconciliation", 1, true)
	}

	var stop *struct {
		PausedUntilMS *int64 `json:"paused_until_ms"`
	}
	switch {
	case json.Unmarshal(s.LastLossStop, &stop) != nil:
		report.add("circuit_breaker", 1, true)
	case stop == nil:
		// A null checkpoint also appears when the ledger status could not be read.
		if s.RiskFrozen == nil || (reconciliation != "normal" && reconciliation != "stalled") {
			report.add("circuit_breaker", 1, true)
		}
	case stop.PausedUntilMS == nil:
		report.add("circuit_breaker", 1, true)
	case *stop.PausedUntilMS > nowMS:
		report.add("circuit_breaker", 1, false)
	}

	pending, unknown := 0, 0
	if s.Orders == nil {
		unknown = 1
	} else {
		for _, order := range *s.Orders {
			switch order.State {
			case "Prepared", "Sending", "Acknowledged", "Partial", "Unknown", "CancelPending":
				// The live endpoint exposes the intent observation time as its age reference.
				since := order.ObservedAtMS
				if since <= 0 || since > nowMS {
					unknown++
				} else if nowMS-since >= orderAge.Milliseconds() {
					pending++
				}
			case "Filled", "Canceled", "Rejected":
			default:
				unknown++
			}
		}
	}
	addProbeCounts(report, "order_pending", pending, unknown)
}

func addProbeCounts(report *Report, code string, findings, unavailable int) {
	if findings > 0 {
		report.add(code, findings, false)
	}
	if unavailable > 0 {
		report.add(code, unavailable, true)
	}
}

func (t target) checkAudit(ctx context.Context, report *Report) {
	var audit struct {
		Dropped *int `json:"dropped"`
	}
	err := t.get(ctx, "/api/bot/remote_audit", url.Values{"limit": {"1"}}, &audit)
	switch {
	case err != nil || audit.Dropped == nil || *audit.Dropped < 0:
		report.add("audit_dropped", 1, true)
	case *audit.Dropped > 0:
		report.add("audit_dropped", *audit.Dropped, false)
	}
}

func (t target) checkLog(ctx context.Context, report *Report) {
	var log struct {
		Code  int     `json:"code"`
		Msg   string  `json:"msg"`
		Data  *string `json:"data"`
		Start *int64  `json:"start"`
	}
	err := t.get(ctx, "/api/bot/log", url.Values{"limit": {"4096"}}, &log)
	switch {
	case log.Code == 400 && log.Msg == "no log file":
		report.add("log_unhealthy", 1, false)
	case err != nil || log.Code != 0 || log.Data == nil || log.Start == nil || *log.Start < 0:
		report.add("log_unhealthy", 1, true)
	}
}

func (t target) checkSeries(ctx context.Context, report *Report, at time.Time) {
	missing, unknown := 0, 0
	for _, series := range t.Series {
		period := series.Period.Milliseconds()
		// A slot enters the window once its close is at least Lag old.
		end := at.Add(-series.Lag).Truncate(series.Period).UnixMilli()
		start := end - int64(series.Bars)*period
		if start <= 0 {
			unknown++
			continue
		}
		query := url.Values{
			"source":    {"kline"},
			"sid":       {strconv.FormatInt(int64(series.SID), 10)},
			"timeframe": {series.Timeframe},
			"fields":    {"close"},
			"start":     {strconv.FormatInt(start, 10)},
			"end":       {strconv.FormatInt(end, 10)},
			"limit":     {strconv.Itoa(series.Bars)},
		}
		count, ok := t.missingSlots(ctx, query, start, end, period, series.Bars)
		if ok {
			missing += count
		} else {
			unknown++
		}
	}
	addProbeCounts(report, "data_gap", missing, unknown)
}

func (t target) missingSlots(ctx context.Context, query url.Values, start, end, period int64, bars int) (int, bool) {
	var series struct {
		Data json.RawMessage `json:"data"`
	}
	if err := t.get(ctx, "/api/bot/kline/series", query, &series); err != nil {
		return 0, false
	}
	var rows []struct {
		TimeMS int64
		Closed *bool
	}
	// The series API marshals a nil row slice as a null data field.
	if err := json.Unmarshal(series.Data, &rows); err != nil {
		return 0, false
	}
	seen := make(map[int64]struct{}, bars)
	for _, row := range rows {
		if row.TimeMS <= 0 {
			return 0, false
		}
		if row.Closed != nil && !*row.Closed {
			continue
		}
		if row.TimeMS >= start && row.TimeMS < end && (row.TimeMS-start)%period == 0 {
			seen[row.TimeMS] = struct{}{}
		}
	}
	return bars - len(seen), true
}
