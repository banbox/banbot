package engine

import (
	"testing"

	"github.com/banbox/banbot/strat/refusal"
)

func TestRefusalLogIsBoundedPerAccountAndNeverBlocks(t *testing.T) {
	s := &State{}
	s.NoteRefusal(refusal.Refusal{Account: "a"}) // before EnableRefusalLog nothing is kept
	s.refusals.Store(&refusalLog{rings: map[string]*refusalRing{}})
	for i := 0; i < refusalRingSize+5; i++ {
		s.NoteRefusal(refusal.Refusal{Account: "a", TimeMS: int64(i)})
	}
	s.NoteRefusal(refusal.Refusal{Account: "b", TimeMS: 9})
	view := s.Refusals("a")
	if len(view.Records) != refusalRingSize || view.Records[0].TimeMS != refusalRingSize+4 ||
		view.Records[refusalRingSize-1].TimeMS != 5 || len(s.Refusals("b").Records) != 1 {
		t.Fatalf("kept %d, first %d last %d", len(view.Records), view.Records[0].TimeMS, view.Records[len(view.Records)-1].TimeMS)
	}
	log := s.refusals.Load()
	log.mu.Lock()
	s.NoteRefusal(refusal.Refusal{Account: "a"}) // a busy log drops instead of waiting
	log.mu.Unlock()
	if got := s.Refusals("a").Dropped; got != 1 {
		t.Fatalf("dropped = %d", got)
	}
}

func TestRefusalRecordingAllocatesNothing(t *testing.T) {
	off := &State{}
	on := &State{}
	on.refusals.Store(&refusalLog{rings: map[string]*refusalRing{"a": {rows: make([]RefusalRecord, 0, refusalRingSize)}}})
	r := refusal.Refusal{Account: "a", Pair: "BTC", Code: "below_lot"}
	for name, s := range map[string]*State{"disabled": off, "enabled": on} {
		if n := testing.AllocsPerRun(1000, func() { s.NoteRefusal(r) }); n != 0 {
			t.Errorf("%s: %v allocations", name, n)
		}
	}
}
