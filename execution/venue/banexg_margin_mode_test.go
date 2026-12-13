package venue

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)


type marginModeSession struct {
	*fakeBanexgSession
	fail  *errs.Error
	calls []string
}


func (e *marginModeSession) SetMarginMode(symbol, mode string, params map[string]any) (map[string]any, *errs.Error) {
	if e.fail != nil {
		return nil, e.fail
	}
	e.calls = append(e.calls, fmt.Sprintf("%s=%s", symbol, mode))
	return map[string]any{}, nil
}


func (e *marginModeSession) SetLeverage(leverage float64, symbol string, params map[string]any) (map[string]any, *errs.Error) {
	e.calls = append(e.calls, fmt.Sprintf("%s=x%g", symbol, leverage))
	return map[string]any{}, nil
}


// A declared margin mode is set through banexg before the leverage and before any order; a venue that cannot
// switch it refuses isolated at registration, and a failing switch keeps orders blocked.
func TestBanexgDeclaredMarginMode(t *testing.T) {
	ctx := context.Background()
	_, _, base, _, config := banexgFixture(t)
	config.Instruments[0].MarginMode = banexg.MarginIsolated
	config.Instruments[0].Leverage = 3

	t.Run("venue without the capability refuses isolated", func(t *testing.T) {
		_, err := NewBanexgAdapter(ctx, base, config)
		if err == nil || !strings.Contains(err.Error(), "margin_mode isolated") {
			t.Fatalf("isolated accepted on a venue that cannot switch: %v", err)
		}
	})
	t.Run("cross needs nothing from the venue", func(t *testing.T) {
		cross := config
		cross.Instruments = []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: ledgerInstrument(), MarginMode: banexg.MarginCross}}
		adapter, err := NewBanexgAdapter(ctx, base, cross)
		if err != nil {
			t.Fatal(err)
		}
		if err := adapter.ApplyLeverage(ctx); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("unknown mode", func(t *testing.T) {
		bad := config
		bad.Instruments = []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: ledgerInstrument(), MarginMode: "portfolio"}}
		if _, err := NewBanexgAdapter(ctx, &marginModeSession{fakeBanexgSession: base}, bad); err == nil {
			t.Fatal("unknown margin mode accepted")
		}
	})
	t.Run("applied before the leverage, once", func(t *testing.T) {
		session := &marginModeSession{fakeBanexgSession: base}
		adapter, err := NewBanexgAdapter(ctx, session, config)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			if err := adapter.ApplyLeverage(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if got := strings.Join(session.calls, ","); got != "BTC/USDT:USDT=isolated,BTC/USDT:USDT=x3" {
			t.Fatalf("venue calls = %s", got)
		}
	})
	t.Run("a venue refusal keeps orders blocked", func(t *testing.T) {
		session := &marginModeSession{fakeBanexgSession: base, fail: errs.NewMsg(errs.CodeRunTime, "positions exist")}
		adapter, err := NewBanexgAdapter(ctx, session, config)
		if err != nil {
			t.Fatal(err)
		}
		if err := adapter.ApplyLeverage(ctx); err == nil || !strings.Contains(err.Error(), "positions exist") {
			t.Fatalf("venue refusal hidden: %v", err)
		}
		if _, err := adapter.Submit(ctx, ledger.OrderIntent{Instrument: ledgerInstrument()}, "exec-test"); err == nil || base.creates != 0 {
			t.Fatalf("order reached the venue without the margin mode: %v creates=%d", err, base.creates)
		}
	})
}
