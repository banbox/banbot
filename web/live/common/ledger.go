package common

import (
	"context"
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
	NowMS   func() int64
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
		}
		for last := m.LastMS.Load(); now > last; last = m.LastMS.Load() {
			if m.LastMS.CompareAndSwap(last, now) {
				break
			}
		}
		return
	}
}

func (h *Core) DashboardLedgerBinding(includeFactorOnly bool) DashboardLedger {
	return h.Deps.DashboardLedger(includeFactorOnly)
}

func (h *Core) ReadDashboardLedger(ctx context.Context, includeFactorOnly bool) DashboardLedger {
	return h.DashboardLedgerBinding(includeFactorOnly).Read(ctx)
}

func (h *Core) DashboardContext() (context.Context, context.CancelFunc) {
	ctx := context.Background()
	if h.Deps.Core != nil && h.Deps.Core.Context() != nil {
		ctx = h.Deps.Core.Context()
	}
	return context.WithTimeout(ctx, 3*time.Second)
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
