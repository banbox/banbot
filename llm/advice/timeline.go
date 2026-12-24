package advice

import (
	"sync"
	"time"
)

// AllInstruments is the instrument of a posture that covers every instrument of its policy.
const AllInstruments = "*"

// MaxPostureTTL is the longest a posture may stay in force.
const MaxPostureTTL = 24 * time.Hour

// PostureState says whether a posture is in force. In effective mode anything but PostureActive means that
// nothing new may be opened.
type PostureState int

const (
	PostureNone          PostureState = iota // there is no posture
	PostureActive                            // the record returned with it is in force
	PostureExpired                           // the latest one ran out
	PostureNotYetVisible                     // there is one, but it is not visible at that time
)

// postureKey separates postures by source, so that a pushed one cannot replace the engine's own.
type postureKey struct {
	policy, instrument string
	pushed             bool
}

func keyOf(r Record) postureKey {
	return postureKey{r.Policy, r.Instrument, r.PromptID == ""} // pushed postures have no prompt
}

func usablePosture(r Record) bool {
	return r.Kind == KindPosture && r.Status == StatusOK && r.VisibleAtMS > 0 && r.ExpiresAtMS > r.VisibleAtMS &&
		r.Verdict.Kind == KindPosture && r.Verdict.sane()
}

// olderThan orders records by the question asked, then by when the answer became visible: a slow answer to
// an older question does not replace the answer to a newer one.
func olderThan(a, b Record) bool {
	return a.AskedMS < b.AskedMS || a.AskedMS == b.AskedMS && a.VisibleAtMS < b.VisibleAtMS
}

// Timeline holds the current posture per policy, instrument and source (engine or pushed). It is safe for
// concurrent use; the zero value is empty. Keep one per account.
type Timeline struct{ set postureSet }

// Put publishes a posture, computed or pushed. Only ok paper and push records are taken: shadow decisions
// are never applied (see ShadowTimeline), and a failed round leaves the earlier posture to run out. A record
// older than the current one of its source is ignored.
func (t *Timeline) Put(rec Record) {
	if rec.Mode == ModePaper || rec.Mode == ModePush {
		t.set.put(rec)
	}
}

// At returns the posture in force at nowMS. The sources and the instrument's own and AllInstruments
// postures that are in force are combined into what all of them allow.
func (t *Timeline) At(policy, instrument string, nowMS int64) (Record, PostureState) {
	return t.set.at(policy, instrument, nowMS)
}

// ShadowTimeline shows what shadow postures would have allowed, for reporting only. It takes no other mode.
type ShadowTimeline struct{ set postureSet }

func (t *ShadowTimeline) Put(rec Record) {
	if rec.Mode == ModeShadow {
		t.set.put(rec)
	}
}

func (t *ShadowTimeline) At(policy, instrument string, nowMS int64) (Record, PostureState) {
	return t.set.at(policy, instrument, nowMS)
}

type postureSet struct {
	mu     sync.RWMutex
	latest map[postureKey]Record
}

func (s *postureSet) put(rec Record) {
	if !usablePosture(rec) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.latest == nil {
		s.latest = map[postureKey]Record{}
	}
	key := keyOf(rec)
	if cur, ok := s.latest[key]; !ok || !olderThan(rec, cur) {
		s.latest[key] = rec
	}
}

func (s *postureSet) at(policy, instrument string, nowMS int64) (Record, PostureState) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return combinedPosture(policy, instrument, func(key postureKey) (Record, PostureState) {
		rec, ok := s.latest[key]
		switch {
		case !ok:
			return Record{}, PostureNone
		case nowMS < rec.VisibleAtMS:
			return Record{}, PostureNotYetVisible
		case nowMS >= rec.ExpiresAtMS:
			return Record{}, PostureExpired
		}
		return rec, PostureActive
	})
}

// combinedPosture merges the postures of an instrument, those of AllInstruments and both sources.
func combinedPosture(policy, instrument string, find func(postureKey) (Record, PostureState)) (Record, PostureState) {
	instruments := []string{instrument}
	if instrument != AllInstruments {
		instruments = append(instruments, AllInstruments)
	}
	var out Record
	state := PostureNone
	for _, ins := range instruments {
		for _, pushed := range []bool{false, true} {
			rec, found := find(postureKey{policy, ins, pushed})
			switch {
			case found == PostureActive && state == PostureActive:
				out = stricter(out, rec)
			case found == PostureActive:
				out, state = rec, PostureActive
			case state == PostureNone || state == PostureNotYetVisible && found == PostureExpired:
				state = found
			}
		}
	}
	return out, state
}

// stricter returns the newer record with the verdict narrowed to what both allow.
func stricter(a, b Record) Record {
	if olderThan(a, b) {
		a, b = b, a
	}
	v := &a.Verdict
	v.AllowLong = v.AllowLong && b.Verdict.AllowLong
	v.AllowShort = v.AllowShort && b.Verdict.AllowShort
	v.Ratio = min(v.Ratio, b.Verdict.Ratio)
	v.Allow = (v.AllowLong || v.AllowShort) && v.Ratio > 0
	a.ExpiresAtMS = min(a.ExpiresAtMS, b.ExpiresAtMS)
	return a
}
