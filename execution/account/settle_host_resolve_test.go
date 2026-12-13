package account

import (
	"strconv"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

func utcTestMS(t testing.TB, at string) int64 {
	t.Helper()
	v, err := time.ParseInLocation("2006-01-02 15:04", at, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	return v.UnixMilli()
}

// A bond coupon receivable takes its pay date from the declaring event only when the bond's own schedule lists it.
func TestSettleHostLegacyCouponReceivableUsesTheBondSchedule(t *testing.T) {
	terms := &ledger.BondTerms{Face: 1000, Coupon: 0.04, Freq: 2, IssueMS: utcTestMS(t, "2023-07-15 00:00"), MaturityMS: utcTestMS(t, "2026-01-15 00:00"), DayCount: "30/360"}
	coupons, err := terms.Coupons(0, terms.MaturityAtMS())
	if err != nil || len(coupons) < 2 {
		t.Fatalf("coupons %v %v", coupons, err)
	}
	h := &SettleHost{emitter: ledger.NewSettleEmitter()}
	h.Emitter().Track(ledger.SettleInstrument{ID: "b1", Bond: terms})
	id := func(at int64) string { return "coupon:b1:" + strconv.FormatInt(at, 10) }
	if got, reason, err := h.resolvePayTime(ledger.Receivable{ID: id(coupons[1].AtMS), Instrument: "b1", Amount: dnum.NewFromInt(1)}); err != nil || got != coupons[1].AtMS {
		t.Fatalf("scheduled coupon = %d (%s, %v), want %d", got, reason, err, coupons[1].AtMS)
	}
	if got, reason, _ := h.resolvePayTime(ledger.Receivable{ID: id(coupons[1].AtMS + 1), Instrument: "b1"}); got != 0 || reason == "" {
		t.Fatalf("a date outside the schedule = %d (%q), want unresolved", got, reason)
	}
	if got, reason, _ := h.resolvePayTime(ledger.Receivable{ID: "mystery", Instrument: "b1"}); got != 0 || reason == "" {
		t.Fatalf("an unknown event = %d (%q), want unresolved", got, reason)
	}
}
