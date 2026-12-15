package metrics

import (
	"math"
	"testing"
)

func TestStrategyEquityBuilderSumRuleAndShape(t *testing.T) {
	b := NewStrategyEquityBuilder("USDT", 100)
	b.AddDay(1, 100, nil, nil)
	b.AddDay(2, 112, map[string]float64{"a": 10, "b": 1.5}, map[string]float64{"m": 11.5})
	b.AddDay(3, 90, map[string]float64{"a": -5, "b": math.NaN()}, map[string]float64{"m": -5, "z": math.Inf(1)})
	se := b.Build()
	for i := range se.Dates {
		for _, d := range []*EquityDim{&se.Strategies, &se.Markets} {
			if got := se.SumDim(d, i); math.Abs(got-se.Equity[i]) > 1e-12 {
				t.Fatalf("row %d: %v != %v", i, got, se.Equity[i])
			}
		}
	}
	// a non-finite contribution is dropped into the remainder instead of poisoning the series
	if se.Strategies.Series["b"][2] != 0 || se.Strategies.Unattributed[2] != -5 || se.Markets.Unattributed[2] != -5 {
		t.Fatalf("%+v", se)
	}
	if se.Strategies.Unattributed[0] != 0 || se.SchemaVersion != 1 || se.SumRule != StrategyEquitySumRule {
		t.Fatalf("%+v", se)
	}
	empty := NewStrategyEquityBuilder("", 1).Build()
	if empty.Dates == nil || empty.Equity == nil || empty.Strategies.Series == nil || empty.Markets.Unattributed == nil {
		t.Fatal("an empty block must not carry nil lists or maps")
	}
}

func TestAttributeOrdersLiveEndAndUnknownNames(t *testing.T) {
	day := int64(86400000)
	orders := []AttrOrder{
		{Strategy: "", Market: "", EnterMS: 10, ExitMS: day / 2, Profit: 3},
		{Strategy: "s", Market: "m", EnterMS: day / 2, ExitMS: 0, Profit: 1.25},
	}
	marks := []DayMark{{EndMS: day, Equity: 100 + 3}, {EndMS: day + 5, Equity: 100 + 3 + 1.25}}
	se := AttributeOrders(orders, marks, 100, "USDT", nil, true, true)
	// day 1: order 2 is open, unvalued: deduced to its strategy (the only open one)
	if se.Strategies.Series[UnknownDim][0] != 3 || se.Strategies.Series["s"][0] != 0 {
		t.Fatalf("%+v", se.Strategies)
	}
	if se.Strategies.Series["s"][1] != 1.25 || se.Strategies.Unattributed[1] != 0 {
		t.Fatalf("live end: %+v", se.Strategies)
	}
	for i := range se.Dates {
		if got := se.SumDim(&se.Markets, i); math.Abs(got-se.Equity[i]) > 1e-12 {
			t.Fatalf("row %d: %v != %v", i, got, se.Equity[i])
		}
	}
}
