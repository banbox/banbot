package trader

import (
	"testing"
	"time"
)

// An idle robot (an open position, no new fact at the Hub) must not rewrite its journal: every poll tick used to
// marshal the whole journal and fsync it twice.
func TestLiveIdlePollDoesNotPersistTheJournal(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("ag2404", 5000)
	w.setPrice("ag2405", 5100)
	rt := w.start()
	t.Cleanup(rt.Stop)
	fvStartRoll(t, w, rt, true)
	a := rt.account(fvAccFut)
	if err := a.mgr.Poll(false); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond) // the background ticker settles whatever the last bar left
	if err := a.mgr.Poll(false); err != nil {
		t.Fatal(err)
	}
	const ticks = 100
	before := a.mgr.JournalSaves()
	start := time.Now()
	for i := 0; i < ticks; i++ {
		if err := a.mgr.Poll(false); err != nil {
			t.Fatal(err)
		}
	}
	elapsed := time.Since(start)
	time.Sleep(500 * time.Millisecond) // and about five background ticks
	saves := a.mgr.JournalSaves() - before
	allocs := testing.AllocsPerRun(50, func() { _ = a.mgr.Poll(false) })
	t.Logf("idle: %d saves over %d direct polls + ~5 ticks; %.0f allocs/poll (fake hub incl.); %v/poll", saves, ticks, allocs, elapsed/ticks)
	if saves != 0 {
		t.Fatalf("an idle poll persisted the journal %d times", saves)
	}
	if err := a.mgr.AuditJournal(); err != nil {
		t.Fatal(err)
	}
}
