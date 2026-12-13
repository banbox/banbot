package venue

import "testing"

func TestIndexMarketUnits(t *testing.T) {
	a, b := cashOption("call"), cashOption("put")
	a.ID, b.ID = "a", "b"
	by, ins, syms, err := indexMarketUnits([]BanexgInstrument{{Symbol: "A", Instrument: a}, {Symbol: "B", Instrument: b}})
	if err != nil || len(by) != 2 || len(ins) != 2 || syms[0] != "A" || syms[1] != "B" {
		t.Fatalf("got %v %v %v %v", by, ins, syms, err)
	}
	if _, _, _, err := indexMarketUnits([]BanexgInstrument{{Symbol: "A", Instrument: a}, {Symbol: "A", Instrument: b}}); err == nil {
		t.Fatal("duplicate symbol must fail")
	}
	if _, _, _, err := indexMarketUnits([]BanexgInstrument{{Symbol: "A", Instrument: a}, {Symbol: "B", Instrument: a}}); err == nil {
		t.Fatal("duplicate instrument id must fail")
	}
	if _, _, _, err := indexMarketUnits([]BanexgInstrument{{Symbol: "", Instrument: a}}); err == nil {
		t.Fatal("empty symbol must fail")
	}
}
