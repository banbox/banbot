package venue

import (
	"context"
	"errors"
	"sync"
	"testing"

	accountpkg "github.com/banbox/banbot/execution/account"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/calendar"
)

// countingSink counts the deliveries a SettleHost makes to the paper venue's market-state input.
type countingSink struct {
	accountpkg.MarketStateSink
	mu    sync.Mutex
	calls int
	err   error
}

func (c *countingSink) SetMarketState(ctx context.Context, instrument string, state ledger.MarketState) error {
	c.mu.Lock()
	c.calls++
	err := c.err
	c.mu.Unlock()
	if err != nil {
		return err
	}
	return c.MarketStateSink.SetMarketState(ctx, instrument, state)
}

func marketOf(a *PaperAdapter, instrument string) ledger.MarketState {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.market[instrument]
}

// An embedded account hands the market state of every closed bar to its paper venue through the account's serial
// section (SharedAccountBorrow.SetMarketState); an unchanged state is not delivered again.
func TestSettleHostFeedsEmbeddedPaperMarketState(t *testing.T) {
	w := newSettleWorld(t, true)
	sink := &countingSink{MarketStateSink: w.a.borrow}
	h := accountpkg.NewSettleHost([]accountpkg.SettleUnit{{Symbol: "600000", Instrument: w.sh}}, w.calendars(), sink, func(ledger.BookEvent) error { return nil })
	if !w.a.borrow.IsSimulated() {
		t.Fatal("fixture: a paper account")
	}
	band := map[string]any{"close": 10.0, "limit_up": 11.0, "limit_down": 9.0}
	if err := h.ObserveBar(t.Context(), "600000", w.at("2024-03-04 10:01"), band); err != nil {
		t.Fatal(err)
	}
	got := marketOf(w.a.venue, w.sh.ID)
	if got.LimitUp != 11 || got.LimitDown != 9 || got.OutOfSession || got.Session != calendar.KindRegular {
		t.Fatalf("paper market state %+v", got)
	}
	if err := h.ObserveBar(t.Context(), "600000", w.at("2024-03-04 10:01"), band); err != nil {
		t.Fatal(err)
	}
	if sink.calls != 1 {
		t.Fatalf("an unchanged state was delivered %d times", sink.calls)
	}
	// the lunch break: the session part of the state changes with the bar's end
	if err := h.ObserveBar(t.Context(), "600000", w.at("2024-03-04 12:01"), band); err != nil {
		t.Fatal(err)
	}
	if got = marketOf(w.a.venue, w.sh.ID); !got.OutOfSession || sink.calls != 2 {
		t.Fatalf("lunch break state %+v after %d deliveries", got, sink.calls)
	}
}

// failingMarketPort is a Hub port whose market-state message fails until healed.
type failingMarketPort struct {
	accountpkg.SettlePort
	mu   sync.Mutex
	err  error
	sent []ledger.MarketState
}

func (f *failingMarketPort) SetMarketState(_ context.Context, _ ledger.AccountKey, _ string, state ledger.MarketState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.sent = append(f.sent, state)
	return nil
}

// A robot behind a Hub port sends the market state over the port (the Hub applies it to its paper venue); a
// failing delivery never fails the bar and is sent again with the next one. A port without the message gives no
// sink.
func TestSettleHostFeedsRemotePaperMarketState(t *testing.T) {
	w := newSettleWorld(t, true)
	w.serve(w.a.borrow.Service())
	client := hubpkg.NewHubClient(w.path)
	t.Cleanup(client.Close)
	rs := &hubpkg.RemoteSettle{Port: client, Account: w.key(), Sender: "robot"}
	sink := rs.MarketSink()
	if sink == nil {
		t.Fatal("a Hub client carries the market-state message")
	}
	h := accountpkg.NewSettleHost([]accountpkg.SettleUnit{{Symbol: "600000", Instrument: w.sh}}, w.calendars(), sink, rs.Apply)
	h.SoftMarketState()
	if err := h.ObserveBar(t.Context(), "600000", w.at("2024-03-04 10:01"), map[string]any{"close": 10.0, "limit_up": 11.0, "limit_down": 9.0, "status": "suspended"}); err != nil {
		t.Fatal(err)
	}
	if got := marketOf(w.a.venue, w.sh.ID); got.LimitUp != 11 || got.Status != "suspended" || got.Session != calendar.KindRegular {
		t.Fatalf("the Hub's paper venue was not told: %+v", got)
	}

	port := &failingMarketPort{SettlePort: client, err: errors.New("hub unreachable")}
	rs2 := &hubpkg.RemoteSettle{Port: port, Account: w.key(), Sender: "robot2"}
	h2 := accountpkg.NewSettleHost([]accountpkg.SettleUnit{{Symbol: "600000", Instrument: w.sh}}, w.calendars(), rs2.MarketSink(), rs2.Apply)
	h2.SoftMarketState()
	bar := map[string]any{"close": 10.0, "limit_up": 11.0}
	if err := h2.ObserveBar(t.Context(), "600000", w.at("2024-03-04 10:01"), bar); err != nil {
		t.Fatalf("a failing market-state delivery failed the bar: %v", err)
	}
	port.mu.Lock()
	port.err = nil
	port.mu.Unlock()
	if err := h2.ObserveBar(t.Context(), "600000", w.at("2024-03-04 10:02"), bar); err != nil {
		t.Fatal(err)
	}
	if len(port.sent) != 1 || port.sent[0].LimitUp != 11 {
		t.Fatalf("the state was not sent again after the failure: %+v", port.sent)
	}

	if (&hubpkg.RemoteSettle{Port: struct{ accountpkg.SettlePort }{client}}).MarketSink() != nil {
		t.Fatal("a port without the message must give no sink")
	}
}
