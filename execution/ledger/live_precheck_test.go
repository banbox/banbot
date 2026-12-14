package ledger

import (
	"math"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
)

func TestPreCheckWithoutRulesUsesDefaultLockSemantics(t *testing.T) {
	inst := Instrument{ID: "x"}
	cases := []struct {
		name    string
		side    OrderSide
		opening bool
		q       LiveQuote
		want    FillVerdict
		code    string
	}{
		{"sell locked at the lower limit", Sell, false, LiveQuote{Last: 90, LimitUp: 110, LimitDown: 90}, FillDeferred, rule.LimitDown.String()},
		{"sell inside the band", Sell, false, LiveQuote{Last: 91, LimitUp: 110, LimitDown: 90}, FillAllowed, ""},
		{"buy to cover locked at the upper limit", Buy, false, LiveQuote{Last: 110, LimitUp: 110, LimitDown: 90}, FillDeferred, rule.LimitUp.String()},
		{"sell at the upper limit is not locked", Sell, false, LiveQuote{Last: 110, LimitUp: 110, LimitDown: 90}, FillAllowed, ""},
		{"unknown band sends", Sell, false, LiveQuote{Last: 90}, FillAllowed, ""},
		{"unknown price sends", Sell, false, LiveQuote{LimitUp: 110, LimitDown: 90}, FillAllowed, ""},
		{"suspended", Sell, false, LiveQuote{Last: 100, Status: rule.StatusSuspended}, FillRefused, rule.Suspended.String()},
	}
	for _, c := range cases {
		got, code := inst.PreCheck(c.side, c.opening, c.q, nil, 0)
		if got != c.want || code != c.code {
			t.Errorf("%s: got %v %q want %v %q", c.name, got, code, c.want, c.code)
		}
	}
}

func TestPreCheckDefersOutsideSessions(t *testing.T) {
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: "Asia/Shanghai", From: 20240101, To: 20241231,
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 9 * 60, End: 11 * 60}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	inst := Instrument{ID: "x"}
	day := int64(1709686800000) // 2024-03-06 09:00 +08
	if v, _ := inst.PreCheck(Sell, false, LiveQuote{Last: 100}, cal, day+30*60*1000); v != FillAllowed {
		t.Fatalf("inside the session: %v", v)
	}
	if v, code := inst.PreCheck(Sell, false, LiveQuote{Last: 100}, cal, day+4*3600*1000); v != FillDeferred || code != GuardOutOfSession {
		t.Fatalf("outside the session: %v %q", v, code)
	}
}

func TestMarketableLimitStaysInsideTheBandAndOnTheTickGrid(t *testing.T) {
	tick := dnum.RequireFromString("0.2")
	for _, c := range []struct {
		side        OrderSide
		ref, up, dn float64
		ticks       int
		want        float64
	}{
		{Sell, 100, 110, 90, 5, 99},
		{Buy, 100, 110, 90, 5, 101},
		{Sell, 91, 110, 90, 50, 90},     // clamped to the lower limit
		{Buy, 109, 110, 90, 50, 110},    // clamped to the upper limit
		{Sell, 100.1, 0, 0, 1, 0},       // no band: only the grid
		{Sell, 91, 110, 90.1, 50, 90.2}, // band edge off the grid: the first tick inside
		{Buy, 109, 109.9, 90, 50, 109.8},
	} {
		got, ok := MarketableLimit(c.side, c.ref, tick, c.ticks, c.up, c.dn)
		if !ok {
			t.Fatalf("%+v: not ok", c)
		}
		if c.up == 0 && c.dn == 0 {
			// grid only
			if r := math.Mod(got/0.2, 1); math.Min(r, 1-r) > 1e-6 || got > c.ref {
				t.Errorf("%+v: %v off the grid or not aggressive", c, got)
			}
			continue
		}
		if math.Abs(got-c.want) > 1e-9 {
			t.Errorf("%+v: got %v want %v", c, got, c.want)
		}
		if c.dn > 0 && got < c.dn || c.up > 0 && got > c.up {
			t.Errorf("%+v: %v outside the band", c, got)
		}
	}
	if _, ok := MarketableLimit(Sell, 100, tick, 1, 90.05, 90.15); ok {
		t.Error("a band without a tick inside must not give a price")
	}
	if _, ok := MarketableLimit(Sell, 100, dnum.Zero, 1, 110, 90); ok {
		t.Error("no tick, no price")
	}
}
