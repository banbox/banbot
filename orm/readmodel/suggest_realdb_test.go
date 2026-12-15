package readmodel_test

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestRealDBQuestSuggestValues(t *testing.T) {
	realDBSuggest(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleSuggestValues(t *testing.T) {
	realDBSuggest(t, ormtest.RealDBPgEnv, "timescale")
}

func suggestItem(t *testing.T, s *readmodel.Suggestions, name string) readmodel.Suggestion {
	t.Helper()
	for _, it := range s.Items {
		if it.Name == name {
			return it
		}
	}
	t.Fatalf("no suggestion %q in %+v", name, s.Items)
	return readmodel.Suggestion{}
}

// realDBSuggest: the suggested values of a stored future (multiplier x latest stored close, with the as-of time and
// inputs), of a stored stock (board lot x close, min notional), and the typed reasons without a number when the
// price or the contract facts are missing, on the real backend.
func realDBSuggest(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	fut := readmodeltest.SeedFutureBars(ctx, t, st, seed)
	readmodeltest.SeedBars(ctx, t, st, seed)
	q, conn, connErr := st.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	t.Cleanup(conn.Release)
	r := readmodel.On(q).WithClock(func() time.Time { return time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC) })

	// the future waits for its bars on QuestDB (write-then-read-async): poll for the newest bar
	var got *readmodel.Suggestions
	var err error
	deadline := time.Now().Add(30 * time.Second)
	for {
		got, err = r.SuggestValues(ctx, readmodel.SuggestQuery{Sid: fut.Sid, Profile: "cn_future"})
		if err == nil && got.Inputs.Price == fut.Closes[2] || time.Now().After(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	in := got.Inputs
	if in.Price != 3900 || in.PriceBarMs != fut.Times[2] || in.AsOfMs != fut.Times[2]+86_400_000 || in.Multiplier != 10 || in.LotQty != 1 || in.PriceTimeframe != "1d" {
		t.Fatalf("inputs = %+v", in)
	}
	if v := suggestItem(t, got, readmodel.SuggestLotNotional); v.Value == nil || *v.Value != 10*3900 || v.Reason != "" || v.Currency != "CNY" {
		t.Fatalf("lot notional = %+v", v)
	}
	if v := suggestItem(t, got, readmodel.SuggestLotMargin); v.Value == nil || *v.Value <= 0 || *v.Value > 10*3900 {
		t.Fatalf("lot margin = %+v", v)
	}
	if w, m := suggestItem(t, got, readmodel.SuggestWalletRequired), suggestItem(t, got, readmodel.SuggestLotMargin); w.Value == nil || math.Abs(*w.Value-10**m.Value) > 1e-9 {
		t.Fatalf("wallet = %+v lot margin = %+v", w, m)
	}
	// as-of reads the newest bar that ended by then: the second bar
	asOf, err := r.SuggestValues(ctx, readmodel.SuggestQuery{Sid: fut.Sid, Profile: "cn_future", AsOfMs: fut.Times[1] + 86_400_000, Lots: 2})
	if err != nil || asOf.Inputs.Price != 3850 || asOf.Lots != 2 {
		t.Fatalf("as-of = %+v err = %v", asOf, err)
	}
	if v := suggestItem(t, asOf, readmodel.SuggestLotNotional); v.Value == nil || *v.Value != 10*3850 {
		t.Fatalf("as-of lot notional = %+v", v)
	}
	// before the first bar: no price, no number, a typed reason
	var early, stock *readmodel.Suggestions
	early, err = r.SuggestValues(ctx, readmodel.SuggestQuery{Sid: fut.Sid, Profile: "cn_future", AsOfMs: fut.Times[0]})
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range early.Items {
		if it.Value != nil || it.Reason != readmodel.SuggestNoPrice && it.Reason != readmodel.SuggestMissingInput {
			t.Fatalf("an item without a price carries a number or no reason: %+v", it)
		}
	}
	if early.Inputs.Price != 0 || early.Inputs.AsOfMs != 0 {
		t.Fatalf("inputs = %+v", early.Inputs)
	}
	// the stored stock: one board lot of 100 shares
	for deadline = time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		stock, err = r.SuggestValues(ctx, readmodel.SuggestQuery{Sid: seed.Sids["600519.SH"], Profile: "cn_stock", Timeframe: "1m"})
		if err != nil || stock.Inputs.Price > 0 || time.Now().After(deadline) {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	if stock.Inputs.LotQty != 100 || stock.Inputs.Price <= 0 {
		t.Fatalf("stock inputs = %+v", stock.Inputs)
	}
	if v := suggestItem(t, stock, readmodel.SuggestLotNotional); v.Value == nil || math.Abs(*v.Value-100*stock.Inputs.Price) > 1e-6 {
		t.Fatalf("stock lot notional = %+v", v)
	}
	// an unknown instrument is nil, an unknown profile an argument error
	if none, err := r.SuggestValues(ctx, readmodel.SuggestQuery{Sid: 999999999, Profile: "cn_stock"}); err != nil || none != nil {
		t.Fatalf("unknown instrument: %v %v", none, err)
	}
	if _, err := r.SuggestValues(ctx, readmodel.SuggestQuery{Sid: fut.Sid, Profile: "nope"}); err == nil {
		t.Fatal("unknown profile accepted")
	}
}
