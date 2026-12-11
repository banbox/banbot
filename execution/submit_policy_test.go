package execution

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func policyOwner(t *testing.T, cfg SubmitGuardConfig) (*Store, *OwnerExecutor, *fakeBanexgSession, OrderIntent) {
	t.Helper()
	s, h, exchange, _, config := banexgFixture(t)
	adapter, err := NewBanexgAdapter(context.Background(), exchange, config)
	if err != nil {
		t.Fatal(err)
	}
	owner := &OwnerExecutor{Store: s, Handle: h, Token: h.Token(), Adapter: adapter, Guard: NewSubmitGuard(cfg)}
	intent := planOrder(t, s, "policy", 1, Buy, EntryIntent, map[string]int64{"strategy": 10})
	if err := s.PrepareOrder(context.Background(), intent, 10); err != nil {
		t.Fatal(err)
	}
	return s, owner, exchange, intent
}

func fastGuard() SubmitGuardConfig {
	return SubmitGuardConfig{ThrottleBase: time.Millisecond, ThrottleCap: 4 * time.Millisecond, ThrottleTotal: 200 * time.Millisecond, ThrottleAttempts: 4}
}

// A rate limit answered by the venue is repeated with a bounded backoff under the same client order id, and the
// order then goes through.
func TestSubmitThrottledIsRetriedWithinTheBound(t *testing.T) {
	s, owner, exchange, intent := policyOwner(t, fastGuard())
	stored, _ := s.Order(context.Background(), intent.ID)
	calls := 0
	exchange.create = func(_, _, _ string, _, _ float64, params map[string]any) (*banexg.Order, *errs.Error) {
		calls++
		if params[banexg.ParamClientOrderId] != stored.ClientID {
			t.Errorf("a retry changed the client order id: %v", params[banexg.ParamClientOrderId])
		}
		if calls < 3 {
			return nil, errs.NewMsg(errs.CodeRateLimit, "too many requests")
		}
		return &banexg.Order{ID: "venue-1", ClientOrderID: stored.ClientID, Status: banexg.OdStatusOpen}, nil
	}
	if err := owner.Send(intent.ID, 11); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Order(context.Background(), intent.ID)
	if calls != 3 || got.State != OrderAcknowledged {
		t.Fatalf("calls=%d state=%s", calls, got.State)
	}
}

// Past the attempts the order ends refused with the typed throttle code (nothing was created), never Unknown.
func TestSubmitThrottledExhaustionEndsRefused(t *testing.T) {
	s, owner, exchange, intent := policyOwner(t, fastGuard())
	calls := 0
	exchange.create = func(string, string, string, float64, float64, map[string]any) (*banexg.Order, *errs.Error) {
		calls++
		return nil, errs.NewMsg(errs.CodeTemporarilyBanned, "banned")
	}
	if err := owner.Send(intent.ID, 11); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Order(context.Background(), intent.ID)
	if calls != 4 || got.State != OrderRejected || s.orderRefusalCode(context.Background(), got) != RejectVenueThrottled {
		t.Fatalf("calls=%d state=%s code=%s", calls, got.State, s.orderRefusalCode(context.Background(), got))
	}
}

// The total backoff time is a bound of its own.
func TestSubmitThrottledTotalTimeBound(t *testing.T) {
	cfg := SubmitGuardConfig{ThrottleBase: 30 * time.Millisecond, ThrottleCap: 30 * time.Millisecond, ThrottleTotal: 50 * time.Millisecond, ThrottleAttempts: 50}
	s, owner, exchange, intent := policyOwner(t, cfg)
	calls := 0
	exchange.create = func(string, string, string, float64, float64, map[string]any) (*banexg.Order, *errs.Error) {
		calls++
		return nil, errs.NewMsg(errs.CodeRateLimit, "slow down")
	}
	if err := owner.Send(intent.ID, 11); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Order(context.Background(), intent.ID); got.State != OrderRejected || calls > 3 {
		t.Fatalf("calls=%d state=%s", calls, got.State)
	}
}

// An unknown outcome is never resent by the policy; the order stays Unknown.
func TestSubmitUnknownOutcomeIsNeverResent(t *testing.T) {
	s, owner, exchange, intent := policyOwner(t, fastGuard())
	calls := 0
	exchange.create = func(string, string, string, float64, float64, map[string]any) (*banexg.Order, *errs.Error) {
		calls++
		return nil, errs.NewMsg(errs.CodeExecutionUnknown, "timeout after write")
	}
	if err := owner.Send(intent.ID, 11); err == nil {
		t.Fatal("an unknown outcome must be an error")
	}
	if got, _ := s.Order(context.Background(), intent.ID); got.State != OrderUnknown || calls != 1 {
		t.Fatalf("calls=%d state=%s", calls, got.State)
	}
}

// Every business refusal maps to its typed code and none is retried.
func TestSubmitRefusalCodesAreTypedAndFinal(t *testing.T) {
	cases := map[int]string{errs.CodeInsufficientFunds: RejectVenueInsufficient, errs.CodeInsufficientMargin: RejectVenueMargin,
		errs.CodeRiskLimit: RejectVenueRiskLimit, errs.CodePrecisionViolation: RejectVenuePrecision, errs.CodeReduceOnlyRejected: RejectVenueReduceOnly,
		errs.CodeSymbolInvalid: RejectVenueNotTradable, errs.CodeMarketUnavailable: RejectVenueNotTradable, errs.CodeAccountRestricted: RejectVenueAccount,
		errs.CodePositionModeConflict: RejectVenuePositionMode, errs.CodeOrderRejected: RejectVenueRefused}
	for code, want := range cases {
		code, want := code, want
		t.Run(want, func(t *testing.T) {
			s, owner, exchange, intent := policyOwner(t, fastGuard())
			calls := 0
			exchange.create = func(string, string, string, float64, float64, map[string]any) (*banexg.Order, *errs.Error) {
				calls++
				return nil, errs.NewMsg(code, "refused")
			}
			if err := owner.Send(intent.ID, 11); err != nil {
				t.Fatal(err)
			}
			got, _ := s.Order(context.Background(), intent.ID)
			if calls != 1 || got.State != OrderRejected || s.orderRefusalCode(context.Background(), got) != want || !IsRejectionCode(want) || !IsVenueRejection(want) {
				t.Fatalf("code %d: calls=%d state=%s reason=%s want %s", code, calls, got.State, s.orderRefusalCode(context.Background(), got), want)
			}
		})
	}
}

// The order-rate guard trips on the order that exceeds the window and stays halted until reset.
func TestSubmitGuardTripsAndStaysHalted(t *testing.T) {
	g := NewSubmitGuard(SubmitGuardConfig{MaxOrders: 3, Window: time.Minute})
	var tripped OrderHalt
	g.OnTrip = func(h OrderHalt) { tripped = h }
	now := time.Now()
	for i := 0; i < 3; i++ {
		if err := g.admit(now.Add(time.Duration(i) * time.Millisecond)); err != nil {
			t.Fatal(i, err)
		}
	}
	err := g.admit(now.Add(10 * time.Millisecond))
	var rejection *RejectedError
	if !errors.Is(err, ErrOrderRateHalted) || !errors.As(err, &rejection) || rejection.Code != RejectOrderHalted || !IsRejectionCode(RejectOrderHalted) {
		t.Fatalf("fourth order: %v", err)
	}
	if !tripped.Halted || tripped.Limit != 3 || !g.State().Halted {
		t.Fatalf("state: %+v", tripped)
	}
	if err := g.admit(now.Add(time.Hour)); !errors.Is(err, ErrOrderRateHalted) {
		t.Fatal("a halted account must stay halted even after the window passed")
	}
	g.Reset()
	if err := g.admit(now.Add(2 * time.Hour)); err != nil || g.State().Halted {
		t.Fatal("reset must resume sending", err)
	}
}

// A halted account sends nothing: the order stays Prepared and the adapter is not called.
func TestSubmitGuardHaltedSendsNothing(t *testing.T) {
	s, owner, exchange, intent := policyOwner(t, SubmitGuardConfig{MaxOrders: 1})
	_ = owner.Guard.admit(time.Now())
	_ = owner.Guard.admit(time.Now())
	exchange.create = func(string, string, string, float64, float64, map[string]any) (*banexg.Order, *errs.Error) {
		t.Fatal("a halted account called the venue")
		return nil, nil
	}
	if err := owner.Send(intent.ID, 11); !errors.Is(err, ErrOrderRateHalted) {
		t.Fatal(err)
	}
	if got, _ := s.Order(context.Background(), intent.ID); got.State != OrderPrepared {
		t.Fatal(got.State)
	}
}

func TestSubmitPolicyTableCoversEveryClass(t *testing.T) {
	seen := map[SubmitClass]bool{}
	for _, row := range SubmitPolicyTable {
		seen[row.Class] = true
		if row.Cause == "" || row.Retry == "" || row.Surfaced == "" {
			t.Errorf("incomplete row %+v", row)
		}
	}
	for _, class := range []SubmitClass{ClassRefused, ClassThrottled, ClassUnknown, ClassHalted} {
		if !seen[class] {
			t.Errorf("class %s missing from the table", class)
		}
	}
}
