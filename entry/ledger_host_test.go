package entry

import (
	"errors"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/ledger"
	venuepkg "github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/market/calendar"
)

// The ledger host emits the day rolls of an account's rule-bound instruments through the account's sink, in
// time order and with stable identities: an event the instrument's rules do not have is skipped, a failed one
// stays due and is applied by the next tick.
func TestLedgerHostAppliesDayRollsThroughTheAccountSink(t *testing.T) {
	f := newEntryMarketsFixture(t, core.RunEnvDryRun, func(cfg *config.Config) { delete(cfg.Markets, "crypto_usdc") })
	markets, err := f.session.ensureVenues(f.snapshot, core.RunModeLive)
	if err != nil {
		t.Fatal(err)
	}
	venue, err := f.session.accountVenue(&config.Config{Markets: f.cfg.Markets, Accounts: map[string]*config.AccountConfig{"perp": {Venue: "fxc"}}}, "perp")
	if err != nil {
		t.Fatal(err)
	}
	resolved, _, unitErr := accountUnits(venue, markets, map[int32]ledger.Instrument{1: {ID: f.usdtPerp}}, map[int32]string{1: f.usdtPerp}, "USDT")
	if unitErr != nil || len(resolved) != 1 {
		t.Fatalf("units = %+v, %v", resolved, unitErr)
	}
	units := []venuepkg.BanexgInstrument{resolved[0].Unit, {Symbol: "PLAIN", Instrument: resolved[0].Unit.Instrument.Plain()}}
	if bound := ruleBoundUnits(units); len(bound) != 1 || bound[0].ID != f.usdtPerp {
		t.Fatalf("rule-bound units = %+v", bound)
	}
	var events []ledger.BookEvent
	fail := errors.New("store busy")
	failing := true
	host := newLedgerHost(units, func(string) (*calendar.Calendar, bool) { return calendar.FullDay, true }, nil, func(event ledger.BookEvent) error {
		if failing {
			return fail
		}
		events = append(events, event)
		if event.Kind != ledger.EventRollDay {
			return ledger.ErrNotApplicable
		}
		return nil
	})
	if host.Tracked() != 1 || len(host.Untracked) != 0 {
		t.Fatalf("tracked=%d untracked=%v", host.Tracked(), host.Untracked)
	}
	const day = int64(86400000)
	start := int64(1767225600000) // 2026-01-01T00:00:00Z
	failing = false
	if err := host.Tick(start + day/2); err != nil {
		t.Fatal(err)
	}
	before := len(events)
	failing = true
	if err := host.Tick(start + 2*day + 1); !errors.Is(err, fail) {
		t.Fatalf("a failing sink must surface its error so the event stays due: %v", err)
	}
	failing = false
	if err := host.ObserveBar(t.Context(), f.usdtPerp, start+2*day+60000, map[string]any{"close": 100.0}); err != nil {
		t.Fatal(err)
	}
	rolls, seen := 0, map[string]bool{}
	for _, event := range events[before:] {
		if event.ID == "" || seen[event.ID] {
			t.Fatalf("event identity missing or repeated: %+v", event)
		}
		seen[event.ID] = true
		if event.Kind == ledger.EventRollDay {
			rolls++
		}
	}
	if rolls == 0 {
		t.Fatalf("no day roll reached the account sink after two days: %+v", events)
	}
	// a bar of an instrument the host does not track is ignored
	if err := host.ObserveBar(t.Context(), "PLAIN", start+3*day, nil); err != nil {
		t.Fatal(err)
	}
}
