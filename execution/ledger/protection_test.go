package ledger

import (
	"encoding/json"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
)


func protectionTemplate(side OrderSide) EligibleIntent {
	return EligibleIntent{ID: "protection", Account: AccountKey{VenueSessionIdentity: "test", Account: "a", SettlementDomain: "USDT"}, Strategy: "s", Lot: "l", Instrument: "BTC", Kind: ExitIntent, Side: side}
}


func TestPositionProtectionLegacyScenarios(t *testing.T) {
	for _, tt := range []struct {
		name                           string
		kind                           ProtectionKind
		side                           OrderSide
		distance, limit, first, second string
	}{
		{"long-stop", StopLossProtection, Sell, "5", "0", "96", "95"},
		{"short-stop", StopLossProtection, Buy, "5", "0", "104", "105"},
		{"long-profit", TakeProfitProtection, Sell, "10", "0", "109", "110"},
		{"short-profit", TakeProfitProtection, Buy, "10", "0", "91", "90"},
		{"long-stop-limit", StopLossProtection, Sell, "5", "96", "95", "96"},
		{"short-stop-limit", StopLossProtection, Buy, "5", "104", "105", "104"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec := PositionProtection{Kind: tt.kind, Distance: dnum.RequireFromString(tt.distance), Limit: dnum.RequireFromString(tt.limit), Rate: dnum.RequireFromString("0.5")}
			intent, level, configured, err := PreparePositionProtection(protectionTemplate(tt.side), spec, 7, dnum.NewFromInt(100), 1)
			if err != nil || !configured || intent.QuantitySteps != 3 {
				t.Fatalf("intent=%+v configured=%v err=%v", intent, configured, err)
			}
			steps, err := EvaluatePositionProtection(tt.kind, &intent, level, dnum.RequireFromString(tt.first), 10, 1)
			if err != nil || steps != 0 {
				t.Fatalf("premature protection steps=%d err=%v", steps, err)
			}
			body, err := json.Marshal(intent)
			if err != nil {
				t.Fatal(err)
			}
			var restored EligibleIntent
			if err := json.Unmarshal(body, &restored); err != nil {
				t.Fatal(err)
			}
			steps, err = EvaluatePositionProtection(tt.kind, &restored, level, dnum.RequireFromString(tt.second), 11, 2)
			if err != nil || steps != 3 {
				t.Fatalf("restored protection steps=%d err=%v", steps, err)
			}
		})
	}
}


func TestPositionProtectionTrailingActivationAndRestart(t *testing.T) {
	for _, side := range []OrderSide{Buy, Sell} {
		t.Run(string(side), func(t *testing.T) {
			activation, peak, reversal := int64(110), int64(120), int64(108)
			if side == Buy {
				activation, peak, reversal = 90, 80, 88
			}
			spec := PositionProtection{Kind: TrailingProtection, TrailingPercent: dnum.NewFromInt(10), ActivationPrice: dnum.NewFromInt(activation)}
			intent, level, configured, err := PreparePositionProtection(protectionTemplate(side), spec, 4, dnum.NewFromInt(100), 1)
			if err != nil || !configured {
				t.Fatal(configured, err)
			}
			for _, price := range []int64{100, activation, peak} {
				steps, err := EvaluatePositionProtection(spec.Kind, &intent, level, dnum.NewFromInt(price), 10, 1)
				if err != nil || steps != 0 {
					t.Fatal("premature trailing execution", steps, err)
				}
			}
			body, _ := json.Marshal(intent)
			var restored EligibleIntent
			if err := json.Unmarshal(body, &restored); err != nil {
				t.Fatal(err)
			}
			steps, err := EvaluatePositionProtection(spec.Kind, &restored, level, dnum.NewFromInt(reversal), 11, 2)
			if err != nil || steps != 4 || !restored.TrailingAnchor.Equal(dnum.NewFromInt(peak)) {
				t.Fatal("lost trailing checkpoint", restored, steps, err)
			}
		})
	}
}


func TestPositionProtectionRejectsInvalidPolicyAndSkipsUnset(t *testing.T) {
	for _, spec := range []PositionProtection{
		{Kind: StopLossProtection, Level: dnum.NewFromInt(95), Rate: dnum.NewFromInt(2)},
		{Kind: StopLossProtection, Distance: dnum.NewFromInt(101)},
		{Kind: TrailingProtection, TrailingPercent: dnum.NewFromInt(100)},
		{Kind: "unknown", Level: dnum.NewFromInt(95)},
	} {
		if _, _, _, err := PreparePositionProtection(protectionTemplate(Sell), spec, 10, dnum.NewFromInt(100), 0); err == nil {
			t.Fatalf("invalid protection accepted: %+v", spec)
		}
	}
	for _, kind := range []ProtectionKind{StopLossProtection, TakeProfitProtection, TrailingProtection} {
		if _, _, configured, err := PreparePositionProtection(protectionTemplate(Sell), PositionProtection{Kind: kind}, 10, dnum.NewFromInt(100), 0); err != nil || configured {
			t.Fatal("unset protection must not create an order", kind, configured, err)
		}
	}
}


func TestPositionProtectionTakeProfitLimitLatchAndTerminalState(t *testing.T) {
	spec := PositionProtection{Kind: TakeProfitProtection, Level: dnum.NewFromInt(110), Limit: dnum.NewFromInt(111)}
	intent, level, configured, err := PreparePositionProtection(protectionTemplate(Sell), spec, 3, dnum.NewFromInt(100), 1)
	if err != nil || !configured {
		t.Fatal(configured, err)
	}
	for _, price := range []int64{110, 109} {
		steps, err := EvaluatePositionProtection(spec.Kind, &intent, level, dnum.NewFromInt(price), 10, 1)
		if err != nil || steps != 0 || !intent.Triggered {
			t.Fatal("take-profit must latch independently of its limit", intent, steps, err)
		}
	}
	steps, err := EvaluatePositionProtection(spec.Kind, &intent, level, dnum.NewFromInt(111), 11, 2)
	if err != nil || steps != 3 {
		t.Fatal(steps, err)
	}
	intent.State = Canceled
	if steps, err := EvaluatePositionProtection(spec.Kind, &intent, level, dnum.NewFromInt(111), 12, 3); err != nil || steps != 0 {
		t.Fatal("canceled protection reactivated", steps, err)
	}
}


func TestPositionProtectionUsesAbsoluteLevelAndFloorsPartialQuantity(t *testing.T) {
	spec := PositionProtection{Kind: StopLossProtection, Level: dnum.NewFromInt(90), Distance: dnum.NewFromInt(5), Rate: dnum.RequireFromString("0.1")}
	intent, level, configured, err := PreparePositionProtection(protectionTemplate(Sell), spec, 10, dnum.NewFromInt(100), 1)
	if err != nil || !configured || intent.QuantitySteps != 1 || !level.Equal(spec.Level) {
		t.Fatal("absolute level must take priority over relative distance", intent, level, err)
	}
	if _, _, configured, err := PreparePositionProtection(protectionTemplate(Sell), spec, 3, dnum.NewFromInt(100), 1); err != nil || configured {
		t.Fatal("sub-step partial protection must not round up", configured, err)
	}
}
