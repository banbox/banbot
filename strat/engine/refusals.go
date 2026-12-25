package engine

import (
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/strat/refusal"
)

// refusalRingSize bounds the refusals kept per account.
const refusalRingSize = 500

// RefusalRecord is a kept refusal.Refusal; Seq orders records and pages them.
type RefusalRecord struct {
	Seq int64
	refusal.Refusal
}

// RefusalView is a copy of the kept refusals of one account, newest first. The ring is in memory only: it holds
// what happened since SinceMS, when recording started. Dropped counts refusals (of any account) that were not
// kept because the ring was busy.
type RefusalView struct {
	Records  []RefusalRecord
	SinceMS  int64
	Dropped  int64
	Capacity int
}

type refusalRing struct {
	rows []RefusalRecord
	next int
}

type refusalLog struct {
	mu      sync.Mutex
	seq     int64
	since   int64
	rings   map[string]*refusalRing
	dropped atomic.Int64
}

// EnableRefusalLog starts keeping refused entries, for a live robot with a dashboard. Later calls are no-ops.
func (s *State) EnableRefusalLog() {
	if s != nil {
		s.refusals.CompareAndSwap(nil, &refusalLog{since: s.nowMS(), rings: map[string]*refusalRing{}})
	}
}

// RecordsRefusals implements refusal.Recorder.
func (s *State) RecordsRefusals() bool { return s != nil && s.refusals.Load() != nil }

// NoteRefusal implements refusal.Recorder. The trading goroutine calls it: it never waits (a busy log drops
// the record and counts it) and never panics out.
func (s *State) NoteRefusal(r refusal.Refusal) {
	if s == nil {
		return
	}
	log := s.refusals.Load()
	if log == nil {
		return
	}
	defer func() {
		if recover() != nil {
			log.dropped.Add(1)
		}
	}()
	if !log.mu.TryLock() {
		log.dropped.Add(1)
		return
	}
	defer log.mu.Unlock()
	// every string is bounded: the ring and its replies stay small whatever a strategy passes
	r.Pair, r.TimeFrame = refusal.Bounded(r.Pair, 64), refusal.Bounded(r.TimeFrame, 16)
	r.Strategy, r.Tag = refusal.Bounded(r.Strategy, 100), refusal.Bounded(r.Tag, 64)
	r.Code, r.Msg = refusal.Bounded(r.Code, 64), refusal.Bounded(r.Msg, 200)
	r.AdviceRecordID = refusal.Bounded(r.AdviceRecordID, 64)
	ring := log.rings[r.Account]
	if ring == nil {
		ring = &refusalRing{rows: make([]RefusalRecord, 0, refusalRingSize)}
		log.rings[r.Account] = ring
	}
	log.seq++
	rec := RefusalRecord{Seq: log.seq, Refusal: r}
	if len(ring.rows) < cap(ring.rows) {
		ring.rows = append(ring.rows, rec)
		return
	}
	ring.rows[ring.next] = rec
	ring.next = (ring.next + 1) % len(ring.rows)
}

// Refusals copies the kept refusals of account, newest first.
func (s *State) Refusals(account string) RefusalView {
	view := RefusalView{Records: []RefusalRecord{}, Capacity: refusalRingSize}
	if s == nil {
		return view
	}
	log := s.refusals.Load()
	if log == nil {
		return view
	}
	view.SinceMS, view.Dropped = log.since, log.dropped.Load()
	log.mu.Lock()
	defer log.mu.Unlock()
	ring := log.rings[account]
	if ring == nil {
		return view
	}
	n := len(ring.rows)
	view.Records = make([]RefusalRecord, 0, n)
	for i := n - 1; i >= 0; i-- {
		view.Records = append(view.Records, ring.rows[(ring.next+i)%n])
	}
	return view
}
