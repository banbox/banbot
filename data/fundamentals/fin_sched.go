package fundamentals

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

const (
	finDayMS = int64(86400000)
	// FinSyncDelayMS is how long after a market's session close its scheduled fundamentals sync runs: sources
	// publish the day's reports and valuation snapshots after the close.
	FinSyncDelayMS = 30 * 60000
	// finScheduledIntervalMS is the minimum interval of a scheduled sync. It is shorter than the default of
	// fin.SyncFundamentalsDue so that the sync after today's close is not skipped because the runtime was
	// started (and synced) this morning.
	finScheduledIntervalMS = 4 * 3600000
	finSchedulerTick       = time.Minute
)

// FinScheduler keeps the fundamentals of a live runtime current on their own schedule, independent of bar
// downloads: once per day for each market, FinSyncDelayMS after that market's last session close of the day (by
// the calendar of the instruments; around-the-clock markets: FinSyncDelayMS after 00:00 UTC), it syncs the
// instruments the strategies read (series.StrategyState.FinDemands) and then refreshes the loaded timelines
// (series.StrategyState.RefreshFundamentals), whether or not this process wrote rows: another process may have.
//
// InstallFundamentals starts one per live runtime. The exported fields are for tests.
type FinScheduler struct {
	// Now is the wall clock (unix ms).
	Now func() int64
	// DelayMS overrides FinSyncDelayMS.
	DelayMS int64
	// Demands lists the instruments to keep current and the statements read for each.
	Demands func() []series.FinDemand
	// Ensure syncs one group of instruments; Refresh reloads the timelines.
	Ensure  func(ctx context.Context, instruments []*orm.Instrument, statements []string, nowMS int64)
	Refresh func(ctx context.Context) (int, *errs.Error)

	Deps *data.RuntimeDeps
	mu   sync.Mutex
	done map[string]int64 // group -> the due time that was served last
}

// NewFinScheduler builds the scheduler of a runtime.
func NewFinScheduler(deps *data.RuntimeDeps) *FinScheduler {
	s := &FinScheduler{Deps: deps, Now: btime.UTCStamp, done: make(map[string]int64)}
	if deps != nil && deps.Strategies != nil {
		s.Demands = deps.Strategies.FinDemands
		s.Refresh = deps.Strategies.RefreshFundamentals
	}
	s.Ensure = func(ctx context.Context, instruments []*orm.Instrument, statements []string, nowMS int64) {
		ensureFundamentals(ctx, deps, instruments, fin.FinSyncOptions{Statements: statements, NowMS: nowMS,
			MinIntervalMS: finScheduledIntervalMS})
	}
	return s
}

// finSyncDueMS is the latest scheduled sync time at or before nowMS on a calendar: delayMS after the last close
// of the most recent trading day (a break inside a trading day is not a close), or delayMS after 00:00 UTC for
// a market that trades around the clock or whose calendar does not cover nowMS.
func finSyncDueMS(cal *calendar.Calendar, nowMS, delayMS int64) int64 {
	if !cal.Full() {
		at := nowMS - delayMS
		for i := 0; i < 8; i++ {
			closeMS, ok := cal.PrevClose(at)
			if !ok {
				break
			}
			if openMS, ok := cal.NextOpen(closeMS); ok {
				day, okDay := cal.TradingDay(closeMS - 1)
				next, okNext := cal.TradingDay(openMS)
				if okDay && okNext && day == next {
					at = closeMS - 1 // a break: look for the close before it
					continue
				}
			}
			return closeMS + delayMS
		}
	}
	at := nowMS - delayMS
	return at - ((at%finDayMS)+finDayMS)%finDayMS + delayMS
}

// RunDue runs the syncs that became due at nowMS and returns how many groups it synced. A group (the
// instruments of one calendar that read the same statements) is first seen without a sync: the load that made
// it known has just synced it.
func (s *FinScheduler) RunDue(ctx context.Context, nowMS int64) int {
	if s == nil || s.Demands == nil {
		return 0
	}
	delay := s.DelayMS
	if delay <= 0 {
		delay = FinSyncDelayMS
	}
	type group struct {
		cal         *calendar.Calendar
		statements  []string
		instruments []*orm.Instrument
	}
	groups := make(map[string]*group)
	var keys []string
	for _, d := range s.Demands() {
		if d.Ins == nil || len(d.Statements) == 0 {
			continue
		}
		key := d.Ins.CalendarID + "|" + strings.Join(d.Statements, ",")
		g := groups[key]
		if g == nil {
			g = &group{cal: d.Ins.Calendar(), statements: d.Statements}
			groups[key] = g
			keys = append(keys, key)
		}
		g.instruments = append(g.instruments, d.Ins)
	}
	sort.Strings(keys)
	ran := 0
	for _, key := range keys {
		g := groups[key]
		due := finSyncDueMS(g.cal, nowMS, delay)
		s.mu.Lock()
		last, seen := s.done[key]
		s.done[key] = max(due, last)
		s.mu.Unlock()
		if !seen || due <= last {
			continue
		}
		if s.Ensure != nil {
			s.Ensure(ctx, g.instruments, g.statements, nowMS)
		}
		ran++
	}
	if ran > 0 && s.Refresh != nil {
		if changed, err := s.Refresh(ctx); err != nil {
			s.Deps.Logger().Warn("refresh fundamentals fail", zap.String("err", err.Short()))
		} else if changed > 0 {
			s.Deps.Logger().Info("fundamentals refreshed", zap.Int("timelines", changed))
		}
	}
	return ran
}

// Run calls RunDue once a minute until ctx is done.
func (s *FinScheduler) Run(ctx context.Context) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ticker := time.NewTicker(finSchedulerTick)
	defer ticker.Stop()
	for {
		s.RunDue(ctx, s.Now())
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
