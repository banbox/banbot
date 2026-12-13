package ormo

import (
	"encoding/gob"
	"math"
	"os"
	"path/filepath"
	"testing"
)

// Historical orders.gob compatibility (doc/project/01_foundation.md, "历史结果文件兼容").
//
// testdata/v0.9.7/orders.gob is the orders.gob a banbot v0.9.7 backtest wrote (212 closed perpetual orders of one
// trend strategy). The writer gob-encodes the exported fields of []*InOutOrder only (IOrder, Enter, Exit, Info and
// the Dirty* flags, which gob writes although their json tag is "-"; readers ignore them); the unexported
// fields of InOutOrder (idKey, state, infoHook, ledger) are never part of the file and LoadOrdersGob rebuilds
// Info from IOrder.Info.
func TestLoadOrdersGobV097Fixture(t *testing.T) {
	ods, err := LoadOrdersGob("testdata/v0.9.7/orders.gob")
	if err != nil {
		t.Fatal(err)
	}
	if len(ods) != 212 {
		t.Fatalf("orders=%d, want 212", len(ods))
	}
	var profit float64
	for i, od := range ods {
		if od == nil || od.IOrder == nil || od.Enter == nil || od.Exit == nil {
			t.Fatalf("order %d lost its legs: %+v", i, od)
		}
		if od.Status != InOutStatusFullExit {
			t.Fatalf("order %d status=%d, want FullExit", od.ID, od.Status)
		}
		if od.Info == nil || od.Info[OdInfoLegalCost] == nil {
			t.Fatalf("order %d: IOrder.Info text was not decoded into Info: %q", od.ID, od.IOrder.Info)
		}
		profit += od.Profit
	}
	if math.Abs(profit-4017.2669675446705) > 1e-9 {
		t.Fatalf("sum profit=%v", profit)
	}
	od := ods[0]
	if od.ID != 6 || od.Symbol != "ADA/USDT:USDT" || od.Sid != 5 || od.Timeframe != "8h" || od.Short || od.Leverage != 2 ||
		od.EnterTag != "signal_long" || od.ExitTag != "signal_close_long" || od.Strategy != "demo" ||
		od.EnterAt != 1651392000000 || od.ExitAt != 1651708815001 || od.QuoteCost != 200 || od.InitPrice != 0.7673 ||
		math.Abs(od.Profit-33.560156274288424) > 1e-12 || math.Abs(od.ProfitRate-0.1681791845366496) > 1e-12 ||
		math.Abs(od.MaxPftRate-0.1699234527687297) > 1e-12 {
		t.Fatalf("IOrder fields: %+v", od.IOrder)
	}
	if od.Enter.Price != 0.7675 || od.Enter.Amount != 260 || od.Enter.Filled != 260 || od.Enter.Side != "buy" ||
		od.Enter.OrderType != "market" || od.Enter.FeeType != "USDT" || !od.Enter.Enter || od.Exit.Enter {
		t.Fatalf("ExOrder fields: %+v", od.Enter)
	}
	if got := od.GetInfoFloat64("funding"); math.Abs(got-0.2004706793808663) > 1e-15 {
		t.Fatalf("info funding=%v", got)
	}
	// the unexported key is rebuilt from the exported fields, so an old order dedups like a new one
	if want := "ADA/USDT:USDT|demo|long|signal_long|1651392000000|5"; od.Key() != want {
		t.Fatalf("Key=%q, want %q", od.Key(), want)
	}
	if od.Ledger() != nil {
		t.Fatal("a v0.9.7 order has no ledger terms")
	}
	// a clone of a loaded old order is usable and equal
	if c := od.Clone(); c.Key() != od.Key() || c.Profit != od.Profit {
		t.Fatalf("clone differs: %+v", c.IOrder)
	}
	// the current writer reads back what it wrote for old orders
	path := filepath.Join(t.TempDir(), "orders.gob")
	if err := DumpOrdersGobItems(path, ods); err != nil {
		t.Fatal(err)
	}
	again, err := LoadOrdersGob(path)
	if err != nil || len(again) != len(ods) || again[211].Profit != ods[211].Profit || again[0].Key() != ods[0].Key() {
		t.Fatalf("rewrite round trip: %v", err)
	}
}

// The shape of orders.gob since v0.3.8: the same exported fields, no OCOGroup. Gob matches fields by name and
// skips unknown ones, so this writes what a v0.3.8 build wrote (types copied from tag v0.3.8, orm/ormo) and the
// current reader must still load it. Fields a later version added (OCOGroup) stay empty.
type v038ExOrder struct {
	ID        int64
	TaskID    int64
	InoutID   int64
	Symbol    string
	Enter     bool
	OrderType string
	OrderID   string
	Side      string
	CreateAt  int64
	Price     float64
	Average   float64
	Amount    float64
	Filled    float64
	Status    int64
	Fee       float64
	FeeQuote  float64
	FeeType   string
	UpdateAt  int64
}

type v038IOrder struct {
	ID          int64
	TaskID      int64
	Symbol      string
	Sid         int64
	Timeframe   string
	Short       bool
	Status      int64
	EnterTag    string
	Stop        float64
	InitPrice   float64
	QuoteCost   float64
	ExitTag     string
	Leverage    float64
	EnterAt     int64
	ExitAt      int64
	Strategy    string
	StgVer      int64
	MaxPftRate  float64
	MaxDrawDown float64
	ProfitRate  float64
	Profit      float64
	Info        string
}

func TestLoadOrdersGobV038Shape(t *testing.T) {
	// gob names the embedded field after its type, so the old writer's embedded IOrder is registered under that
	// name through a field of the same name
	type oldOrder struct {
		IOrder *v038IOrder
		Enter  *v038ExOrder
		Exit   *v038ExOrder
		Info   map[string]interface{}
	}
	old := []*oldOrder{
		{
			IOrder: &v038IOrder{ID: 1, Symbol: "BTC/USDT", Sid: 3, Timeframe: "1h", Status: 4, EnterTag: "long", ExitTag: "tp",
				Strategy: "a", Leverage: 1, QuoteCost: 100, EnterAt: 1700000000000, ExitAt: 1700003600000, Profit: 5, ProfitRate: 0.05,
				Info: `{"stop_after":1700010000000,"custom":"x"}`},
			Enter: &v038ExOrder{ID: 1, Symbol: "BTC/USDT", Enter: true, Side: "buy", Price: 100, Amount: 1, Filled: 1, Status: 2, FeeType: "USDT"},
			Exit:  &v038ExOrder{ID: 2, InoutID: 1, Symbol: "BTC/USDT", Side: "sell", Price: 105, Amount: 1, Filled: 1, Status: 2, FeeType: "USDT"},
		},
		{IOrder: &v038IOrder{ID: 2, Symbol: "ETH/USDT", Status: 1, Short: true, EnterAt: 1700000000000, Strategy: "a", EnterTag: "short"},
			Enter: &v038ExOrder{ID: 3, Symbol: "ETH/USDT", Enter: true, Side: "sell", Price: 10}},
	}
	path := filepath.Join(t.TempDir(), "orders.gob")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := gob.NewEncoder(f).Encode(old); err != nil {
		t.Fatal(err)
	}
	f.Close()
	ods, lerr := LoadOrdersGob(path)
	if lerr != nil {
		t.Fatal(lerr)
	}
	if len(ods) != 2 || ods[0].Symbol != "BTC/USDT" || ods[0].Enter.Price != 100 || ods[0].Exit.Price != 105 || ods[0].Profit != 5 {
		t.Fatalf("v0.3.8 shape not loaded: %+v", ods[0])
	}
	if ods[0].GetInfoString("custom") != "x" || ods[0].OCOGroup != "" {
		t.Fatalf("info/OCOGroup: %+v", ods[0].Info)
	}
	if ods[1].Exit != nil || !ods[1].Short || ods[1].Status != 1 {
		t.Fatalf("open order lost its shape: %+v", ods[1].IOrder)
	}
}
