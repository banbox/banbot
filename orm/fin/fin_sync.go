package fin

import (
	"context"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/internal/lock"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

const (
	finDayMS = int64(86400000)
	// FinRestateWindowMS is how far before the last sync an incremental sync re-requests fiscal periods: a
	// company restates the comparative periods of the last year together with a new report.
	FinRestateWindowMS = 400 * finDayMS
	// FinDailyRestateWindowMS is the same for daily valuation snapshots, which sources correct within days.
	FinDailyRestateWindowMS = 7 * finDayMS
	// FinSyncIntervalMS is the default minimum time between two syncs of one (instrument, statement, period
	// kind): reports are published at most daily.
	FinSyncIntervalMS = 20 * 3600000
)

// FinSyncOptions tunes SyncFinReports. The zero value syncs every statement incrementally.
type FinSyncOptions struct {
	Statements []string // nil = all four
	// NowMS is the time of the sync: the watermark it writes and the publication time of undated restatements.
	NowMS int64
	// SinceMS is the earliest period end requested by the first sync of an instrument (0 = everything the
	// source has). Later syncs continue from the stored watermark.
	SinceMS int64
	// MinIntervalMS skips a (statement, period kind) whose watermark is younger; 0 = FinSyncIntervalMS,
	// negative = always sync.
	MinIntervalMS int64
	// RestateWindowMS overrides how far back an incremental sync re-requests periods (0 = defaults).
	RestateWindowMS int64
	// AssumePubLagMS dates reports the source gives no publication time for: period end + lag. 0 = such
	// reports are not stored, because without a publication time they cannot be read without look-ahead.
	AssumePubLagMS int64
	// Source keys the watermark; "" = the venue id of the exchange.
	Source string
}

// FinSyncResult summarises a sync.
type FinSyncResult struct {
	Requests    int // calls made to the source
	Fetched     int // reports returned
	Written     int
	Unchanged   int
	Restated    int
	Invalid     int      // reports without a usable publication time, period end or period kind
	Skipped     int      // (statement, period kind) pairs whose watermark was fresh
	Unsupported []string // "statement/period" pairs the source does not serve
}

// SyncFinReports downloads the fundamentals of one instrument from a venue with the banexg.FundamentalsFetcher
// capability and appends what is new (SaveFinReports): fiscal reports as the source publishes them (quarter,
// annual), trailing-twelve-month rows the source derives (period "ttm", published when the last of their four
// quarters was), and daily valuation snapshots.
//
// It is incremental: each (statement, period kind) has a fetched-through watermark (GetFinCoverage). The first
// sync requests everything since opts.SinceMS, later ones only the periods that can still change. The watermark
// moves only after the rows are stored and, on QuestDB, readable; a failed or timed-out sync leaves it where it
// was, so the next one repeats the same request and writes nothing twice.
func SyncFinReports(ctx context.Context, q *storage.Queries, exchange banexg.BanExchange, ins *orm.Instrument, opts FinSyncOptions) (*FinSyncResult, *errs.Error) {
	if ins == nil || ins.ID <= 0 {
		return nil, errs.NewMsg(errs.CodeParamRequired, "sync fundamentals: a stored instrument is required")
	}
	fetcher, err := exgvenue.Require[banexg.FundamentalsFetcher](exchange)
	if err != nil {
		return nil, err
	}
	if opts.NowMS <= 0 {
		return nil, errs.NewMsg(errs.CodeParamRequired, "sync fundamentals: NowMS is required")
	}
	statements := opts.Statements
	if statements == nil {
		statements = finStatements
	}
	source := opts.Source
	if source == "" {
		source = exgvenue.VenueID(exchange)
	}
	minInterval := opts.MinIntervalMS
	if minInterval == 0 {
		minInterval = FinSyncIntervalMS
	}
	res := &FinSyncResult{}
	for _, statement := range statements {
		if !IsFinStatement(statement) {
			return res, errs.NewMsg(errs.CodeParamInvalid, "unknown fundamentals statement %q", statement)
		}
		for _, period := range FinPeriods(statement) {
			cov, err := On(q).GetFinCoverage(ctx, statement, period, source, ins.ID)
			if err != nil {
				return res, err
			}
			if cov.ThroughMS > 0 && minInterval > 0 && opts.NowMS-cov.ThroughMS < minInterval {
				res.Skipped++
				continue
			}
			since, from := opts.SinceMS, opts.SinceMS
			if cov.ThroughMS > 0 {
				window := opts.RestateWindowMS
				if window <= 0 {
					window = FinRestateWindowMS
					if period == FinPeriodDaily {
						window = FinDailyRestateWindowMS
					}
				}
				since, from = max(cov.ThroughMS-window, cov.FromMS, 1), cov.FromMS
			}
			reqPeriod := period
			if period == FinPeriodDaily {
				reqPeriod = "" // valuation snapshots have no period argument
			}
			res.Requests++
			reports, err := fetcher.FetchFinReports(ins.Symbol, statement, reqPeriod, since, 0, nil)
			if err != nil {
				if err.Code == errs.CodeNotSupport {
					res.Unsupported = append(res.Unsupported, statement+"/"+period)
					continue
				}
				return res, err
			}
			res.Fetched += len(reports)
			rows := make([]*FinRow, 0, len(reports))
			for _, rep := range reports {
				row := FinRowFromReport(ins.ID, rep)
				if row == nil {
					continue
				}
				if row.Period != period {
					// A "quarter" request returns the source's whole report sequence, in which the
					// fiscal-year report is labelled annual; the annual request stores those.
					if !(period == FinPeriodQuarter && row.Period == FinPeriodAnnual) {
						res.Invalid++
					}
					continue
				}
				if row.PubMS <= 0 && opts.AssumePubLagMS > 0 && row.PeriodEnd > 0 {
					row.PubMS = row.PeriodEnd + opts.AssumePubLagMS
				}
				rows = append(rows, row)
			}
			saved, err := On(q).SaveFinReports(ctx, statement, ins.ID, rows, opts.NowMS)
			if saved != nil {
				res.Written += saved.Written
				res.Unchanged += saved.Unchanged
				res.Restated += saved.Restated
				res.Invalid += saved.Invalid
			}
			if err != nil {
				return res, err
			}
			if err := On(q).SetFinCoverage(ctx, statement, period, source, ins.ID, from, opts.NowMS, cov.HasData || len(reports) > 0); err != nil {
				return res, err
			}
		}
	}
	return res, nil
}

// SyncFundamentalsDue syncs the fundamentals of an instrument when its venue serves them (capability, never a
// venue name) and they are due. It is the automatic hook: best effort, a failure is logged and retried by the
// next call. It returns whether anything was written. Fundamentals follow their own schedule (at most once per
// FinSyncIntervalMS per instrument, enforced by the stored watermark across processes): the hook is called
// where a run needs fundamentals (see data.EnsureFundamentals), not on bar downloads.
func SyncFundamentalsDue(ctx context.Context, q *storage.Queries, exchange banexg.BanExchange, ins *orm.Instrument, opts FinSyncOptions) bool {
	if ins == nil || ins.ID <= 0 || ins.Combined || !exgvenue.Supports[banexg.FundamentalsFetcher](exchange) {
		return false
	}
	seen := &storage.Attached[finSeen](q.Store).LastSeen // when this process last ran SyncFundamentalsDue per instrument: the watermark rows are not even read more than once per interval
	interval := opts.MinIntervalMS
	if interval == 0 {
		interval = FinSyncIntervalMS
	}
	if last, ok := seen.Last(ins.ID); ok && interval > 0 && opts.NowMS >= last && opts.NowMS-last < interval {
		return false
	}
	seen.Mark(ins.ID, opts.NowMS)
	res, err := SyncFinReports(ctx, q, exchange, ins, opts)
	if err != nil {
		seen.Forget(ins.ID)
		log.Warn("sync fundamentals fail", zap.String("symbol", ins.Symbol), zap.Int32("sid", ins.ID), zap.String("err", err.Short()))
	}
	if res != nil && res.Written > 0 {
		log.Info("fundamentals extended", zap.String("symbol", ins.Symbol), zap.Int32("sid", ins.ID),
			zap.Int("written", res.Written), zap.Int("restated", res.Restated))
		return true
	}
	return false
}

// finSeen is when this process last ran SyncFundamentalsDue per instrument.
type finSeen struct{ lock.LastSeen[int32] }
