package common

import (
	"context"
	"github.com/banbox/banbot/orm"
	"math"
	"sync"
	"sync/atomic"
	"time"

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
	// BarMS is the end of the newest closed bar of the finest period seen, ExpectedMS the open of the next bar its
	// calendar expects (BarMS around the clock, the next open across a break or a close).
	BarMS, ExpectedMS, finestMS atomic.Int64
	NowMS                       func() int64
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
			m.noteBar(row, period)
		}
		for last := m.LastMS.Load(); now > last; last = m.LastMS.Load() {
			if m.LastMS.CompareAndSwap(last, now) {
				break
			}
		}
		return
	}
}

// noteBar records a closed bar of the finest period observed so far.
func (m *DashboardMarket) noteBar(row *orm.DataSeries, period int64) {
	if !row.Closed || row.EndMS <= 0 {
		return
	}
	for finest := m.finestMS.Load(); finest == 0 || period < finest; finest = m.finestMS.Load() {
		if m.finestMS.CompareAndSwap(finest, period) {
			break
		}
	}
	if period > m.finestMS.Load() {
		return
	}
	expected := row.EndMS
	if row.Ins != nil {
		if cal := row.Ins.Calendar(); !cal.Full() {
			expected = cal.Bind(period).Next(row.TimeMS)
		}
	}
	storeMax(&m.BarMS, row.EndMS)
	storeMax(&m.ExpectedMS, expected)
}

func storeMax(dst *atomic.Int64, value int64) {
	for last := dst.Load(); value > last && !dst.CompareAndSwap(last, value); last = dst.Load() {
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
