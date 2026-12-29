package common

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/orm"

	"github.com/banbox/banbot/biz"
	dataspider "github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/strat"
	"github.com/gofiber/fiber/v2"
)

// dashboardLedger is the execution ledger the dashboard reads (see biz.DashboardLedger).
type DashboardLedger = biz.DashboardLedger

type DashboardMarket struct {
	LastMS  atomic.Int64
	Periods sync.Map // sid -> *atomic.Int64, latest positive period in milliseconds
	bars    sync.Map // sid -> *feedBar, the newest closed bar of each instrument
	NowMS   func() int64
}

// FeedBar is the newest closed bar of one instrument at its finest observed period. ExpectedMS is the open of the
// next bar its calendar expects: BarMS around the clock, the next open across a break or a close.
type FeedBar struct {
	Symbol                      string
	BarMS, ExpectedMS, PeriodMS int64
}

type feedBar struct {
	mu sync.Mutex
	FeedBar
}

// Lagging is the instrument furthest behind its calendar, measured in its own periods at nowMS; one whose market is
// closed is not behind. tracked limits it to those symbols when not empty (a symbol unknown to the feed always
// counts). ok is false before the first bar.
func (m *DashboardMarket) Lagging(nowMS int64, tracked map[string]bool) (res FeedBar, ok bool) {
	var worst float64
	m.bars.Range(func(_, value any) bool {
		bar := value.(*feedBar)
		bar.mu.Lock()
		b := bar.FeedBar
		bar.mu.Unlock()
		if len(tracked) > 0 && b.Symbol != "" && !tracked[b.Symbol] {
			return true
		}
		if lag := float64(nowMS-b.ExpectedMS) / float64(b.PeriodMS); !ok || lag > worst {
			res, worst, ok = b, lag, true
		}
		return true
	})
	return res, ok
}

func (m *DashboardMarket) Observe(msg *dataspider.SeriesMsg) {
	if m == nil || msg == nil || len(msg.Rows) == 0 {
		return
	}
	for i := len(msg.Rows) - 1; i >= 0; i-- {
		row := msg.Rows[i]
		if row == nil || row.IsWarmUp {
			continue
		}
		now := m.NowMS()
		if msg.TFSecs > 0 {
			period := int64(msg.TFSecs) * 1000
			value, ok := m.Periods.Load(msg.Sid)
			if !ok {
				initial := new(atomic.Int64)
				initial.Store(period)
				value, _ = m.Periods.LoadOrStore(msg.Sid, initial)
			}
			value.(*atomic.Int64).Store(period)
			m.noteBar(msg.Sid, row, period)
		}
		for last := m.LastMS.Load(); now > last; last = m.LastMS.Load() {
			if m.LastMS.CompareAndSwap(last, now) {
				break
			}
		}
		return
	}
}

// noteBar records a closed bar of the finest period observed so far for its instrument.
func (m *DashboardMarket) noteBar(sid int32, row *orm.DataSeries, period int64) {
	if !row.Closed || row.EndMS <= 0 {
		return
	}
	value, ok := m.bars.Load(sid)
	if !ok {
		value, _ = m.bars.LoadOrStore(sid, &feedBar{})
	}
	bar := value.(*feedBar)
	bar.mu.Lock()
	defer bar.mu.Unlock()
	if bar.PeriodMS > 0 && period > bar.PeriodMS || bar.PeriodMS == period && row.EndMS <= bar.BarMS {
		return
	}
	bar.PeriodMS, bar.BarMS, bar.ExpectedMS = period, row.EndMS, row.EndMS
	if row.Ins != nil {
		bar.Symbol = row.Ins.Symbol
		if cal := row.Ins.Calendar(); !cal.Full() {
			bar.ExpectedMS = cal.Bind(period).Next(row.TimeMS)
		}
	}
}

func (h *Core) DashboardLedgerBinding(includeFactorOnly bool) DashboardLedger {
	return h.Deps.DashboardLedger(includeFactorOnly)
}

func (h *Core) ReadDashboardLedger(ctx context.Context, includeFactorOnly bool) DashboardLedger {
	return h.DashboardLedgerBinding(includeFactorOnly).Read(ctx)
}

func (h *Core) DashboardContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(h.Deps.Context(), 3*time.Second)
}

func FiniteNumber(value float64) *float64 {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return nil
	}
	return &value
}

func (h *Core) DashboardMetrics(account string, snapshot *ledger.AccountSnapshot) strat.AccountMetrics {
	if h.GatewayRead {
		return h.GatewayExecutionMetrics(snapshot)
	}
	_, metrics, _, _ := h.ExecutionAccount(account)
	return metrics
}

func (h *Core) DashboardInstrumentSymbols() map[string]string {
	instrumentSymbols := make(map[string]string)
	if bridge := h.Deps.LedgerBridge(); bridge != nil {
		for symbol, instrument := range bridge.Instruments {
			instrumentSymbols[instrument.ID] = symbol
		}
	}
	return instrumentSymbols
}

func (h *Core) DashboardLocalMark(symbols map[string]string, inst ledger.Instrument) dnum.Dec {
	for _, symbol := range []string{symbols[inst.ID], inst.ID} {
		if symbol != "" {
			if price := h.Price(symbol); price > 0 && FiniteNumber(price) != nil {
				return dnum.NewFromFloat(price)
			}
		}
	}
	return dnum.Zero
}

func (h *Core) WithStatusAccount(c *fiber.Ctx, handler FnAccCB) error {
	return WrapAccount(c, func(account string) error {
		if err := h.CheckStatusAccount(account); err != nil {
			return err
		}
		return handler(account)
	})
}

// checkStatusAccount rejects accounts this robot does not serve.
func (h *Core) CheckStatusAccount(account string) error {
	if h.Deps.DefaultAccount != "" && account != h.Deps.DefaultAccount {
		return fiber.NewError(fiber.StatusForbidden, "account unavailable on this robot")
	}
	return nil
}
