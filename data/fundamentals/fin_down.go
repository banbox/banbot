package fundamentals

import (
	"context"
	"fmt"

	"strings"
	"sync"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// FinDownOptions tunes DownFundamentals.
type FinDownOptions struct {
	Statements []string // nil = all
	// SinceMS is the earliest fiscal period end requested from the source for instruments that were never
	// synced (0 = everything the source has).
	SinceMS int64
	// Force ignores the minimum sync interval: every statement is requested again.
	Force bool
	// NowMS is the wall-clock time of the download.
	NowMS int64
	// Sync replaces fin.SyncFinReports.
	Sync func(ctx context.Context, exchange banexg.Venue, ins *orm.Instrument, opts fin.FinSyncOptions) (*fin.FinSyncResult, *errs.Error)
}

// FinDownStat is what a download did for one statement, summed over the instruments.
type FinDownStat struct {
	Statement   string
	Instruments int // instruments synced without an error
	Requests    int
	Fetched     int
	Written     int
	Unchanged   int
	Restated    int
	Invalid     int
	Skipped     int // (instrument, period kind) pairs whose watermark was fresh
	Unsupported int // (instrument, period kind) pairs the source does not serve
	Failed      int // instruments whose sync returned an error
}

// FinDownReport summarises DownFundamentals.
type FinDownReport struct {
	Instruments  int // instruments synced
	NoCapability int // instruments whose data venue does not serve fundamentals (or is offline)
	Statements   []FinDownStat
	FirstErr     *errs.Error
}

// String renders the per-statement summary.
func (r *FinDownReport) String() string {
	if r == nil {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "fundamentals: %d instruments synced, %d without a fundamentals source\n", r.Instruments, r.NoCapability)
	fmt.Fprintf(&b, "%-10s %8s %8s %8s %10s %9s %8s %8s %12s %7s\n", "statement", "requests", "fetched", "written",
		"unchanged", "restated", "invalid", "skipped", "unsupported", "failed")
	for _, st := range r.Statements {
		fmt.Fprintf(&b, "%-10s %8d %8d %8d %10d %9d %8d %8d %12d %7d\n", st.Statement, st.Requests, st.Fetched,
			st.Written, st.Unchanged, st.Restated, st.Invalid, st.Skipped, st.Unsupported, st.Failed)
	}
	if r.FirstErr != nil {
		fmt.Fprintf(&b, "first error: %s\n", r.FirstErr.Short())
	}
	return b.String()
}

// DownFundamentals downloads the fundamentals of instruments, each from the data venue of its market, and
// reports per statement what was requested and stored. It is the explicit form of EnsureFundamentals for the
// fin-down tool: a disabled network is an error instead of a silent no-op, errors of single instruments are
// counted (the first one is kept) and the rest continue.
func DownFundamentals(ctx context.Context, deps *data.RuntimeDeps, instruments []*orm.Instrument, opts FinDownOptions) (*FinDownReport, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "fundamentals download needs runtime dependencies")
	}
	if deps.Core != nil && deps.Core.NetDisabled() {
		return nil, errs.NewMsg(core.ErrBadConfig, "fundamentals download: the network is disabled")
	}
	if opts.NowMS <= 0 {
		return nil, errs.NewMsg(errs.CodeParamRequired, "fundamentals download: NowMS is required")
	}
	statements := opts.Statements
	if len(statements) == 0 {
		statements = fin.FinStatements()
	}
	for _, statement := range statements {
		if !fin.IsFinStatement(statement) {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "unknown fundamentals statement %q, use %v", statement, fin.FinStatements())
		}
	}
	if ctx == nil {
		ctx = deps.Context()
	}
	targets := finSyncTargets(deps, instruments)
	valid := 0
	seen := make(map[int32]bool, len(instruments))
	for _, ins := range instruments {
		if ins != nil && ins.ID > 0 && !ins.Combined && !seen[ins.ID] {
			seen[ins.ID] = true
			valid++
		}
	}
	report := &FinDownReport{Instruments: len(targets), NoCapability: valid - len(targets),
		Statements: make([]FinDownStat, len(statements))}
	for i, statement := range statements {
		report.Statements[i].Statement = statement
	}
	if len(targets) == 0 {
		return report, nil
	}
	base := fin.FinSyncOptions{NowMS: opts.NowMS, SinceMS: opts.SinceMS}
	if opts.Force {
		base.MinIntervalMS = -1
	}
	storage := deps.Store()
	if opts.Sync == nil && storage == nil {
		return nil, errs.NewMsg(core.ErrDbConnFail, "fundamentals download needs a storage")
	}
	var mu sync.Mutex
	jobs := make(chan finSyncTarget)
	var wg sync.WaitGroup
	fail := func(err *errs.Error) {
		mu.Lock()
		if report.FirstErr == nil {
			report.FirstErr = err
		}
		mu.Unlock()
	}
	for i := 0; i < min(finSyncWorkers, len(targets)); i++ {
		wg.Add(1)
		goroutine.Go(ctx, "fundamentals.DownFundamentals", func() {
			defer wg.Done()
			syncOne := opts.Sync
			if syncOne == nil {
				sess, conn, err := storage.Conn(ctx)
				if err != nil {
					fail(err)
					for range jobs {
					}
					return
				}
				defer conn.Release()
				syncOne = func(ctx context.Context, exchange banexg.Venue, ins *orm.Instrument, o fin.FinSyncOptions) (*fin.FinSyncResult, *errs.Error) {
					return fin.SyncFinReports(ctx, sess, exchange, ins, o)
				}
			}
			for target := range jobs {
				for i, statement := range statements {
					if ctx.Err() != nil {
						break
					}
					o := base
					o.Statements = []string{statement}
					res, err := syncOne(ctx, target.exchange, target.ins, o)
					mu.Lock()
					st := &report.Statements[i]
					if res != nil {
						st.Requests += res.Requests
						st.Fetched += res.Fetched
						st.Written += res.Written
						st.Unchanged += res.Unchanged
						st.Restated += res.Restated
						st.Invalid += res.Invalid
						st.Skipped += res.Skipped
						st.Unsupported += len(res.Unsupported)
					}
					if err != nil {
						st.Failed++
						if report.FirstErr == nil {
							report.FirstErr = errs.NewMsg(err.Code, "%s %s: %s", target.ins.Symbol, statement, err.Short())
						}
					} else {
						st.Instruments++
					}
					mu.Unlock()
				}
			}
		})
	}
	for _, target := range targets {
		jobs <- target
	}
	close(jobs)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return report, errs.New(core.ErrRunTime, err)
	}
	return report, nil
}
