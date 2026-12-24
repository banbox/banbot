package advice

import (
	"maps"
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
	return t.set.at(policy, instrument, "", nowMS)
}

// AtSide is At for a new position of one side: the record is the one that limits that side the most.
func (t *Timeline) AtSide(policy, instrument, side string, nowMS int64) (Record, PostureState) {
	return t.set.at(policy, instrument, side, nowMS)
}

// Replaced returns the posture of the same source that is in force when rec becomes visible and that rec, not
// put yet, takes the place of. Within a source the newest posture counts, also when it allows more.
func (t *Timeline) Replaced(rec Record) (Record, bool) { return t.set.replaced(rec) }

// ShadowTimeline shows what shadow postures would have allowed, for reporting only. It takes no other mode.
type ShadowTimeline struct{ set postureSet }

func (t *ShadowTimeline) Put(rec Record) {
	if rec.Mode == ModeShadow {
		t.set.put(rec)
	}
}

func (t *ShadowTimeline) At(policy, instrument string, nowMS int64) (Record, PostureState) {
	return t.set.at(policy, instrument, "", nowMS)
}

func (t *ShadowTimeline) AtSide(policy, instrument, side string, nowMS int64) (Record, PostureState) {
	return t.set.at(policy, instrument, side, nowMS)
}

func (t *ShadowTimeline) Replaced(rec Record) (Record, bool) { return t.set.replaced(rec) }

// Forget drops the postures that become visible after untilMS. A posture is made for its own time, so one from further
// ahead than MaxClockLeadMS was made under a wrong clock: it hides newer ones and would come into force much later.
func (t *Timeline) Forget(untilMS int64) { t.set.forget(untilMS) }

func (t *ShadowTimeline) Forget(untilMS int64) { t.set.forget(untilMS) }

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

func (s *postureSet) forget(untilMS int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	maps.DeleteFunc(s.latest, func(_ postureKey, rec Record) bool { return rec.VisibleAtMS > untilMS })
}

func (s *postureSet) replaced(rec Record) (Record, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cur, ok := s.latest[keyOf(rec)]
	return cur, ok && cur.VisibleAtMS <= rec.VisibleAtMS && rec.VisibleAtMS < cur.ExpiresAtMS
}

func (s *postureSet) at(policy, instrument, side string, nowMS int64) (Record, PostureState) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return combinedPosture(policy, instrument, side, func(key postureKey) (Record, PostureState) {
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

// combinedPosture merges the postures of an instrument, those of AllInstruments and both sources: the verdict is what
// all in force allow, for as long as they all last. Everything else (ID, reason, model) is that of the record that
// limits the side the most, or with side "" both sides together; the newest among equals.
func combinedPosture(policy, instrument, side string, find func(postureKey) (Record, PostureState)) (Record, PostureState) {
	instruments := []string{instrument}
	if instrument != AllInstruments {
		instruments = append(instruments, AllInstruments)
	}
	var active []Record
	state := PostureNone
	for _, ins := range instruments {
		for _, pushed := range []bool{false, true} {
			rec, found := find(postureKey{policy, ins, pushed})
			switch {
			case found == PostureActive:
				active = append(active, rec)
			case state == PostureNone || state == PostureNotYetVisible && found == PostureExpired:
				state = found
			}
		}
	}
	if len(active) == 0 {
		return Record{}, state
	}
	out := active[0]
	for _, rec := range active[1:] {
		if a, b := roomFor(rec, side), roomFor(out, side); a < b || a == b && olderThan(out, rec) {
			out = rec
		}
	}
	for _, rec := range active {
		v := &out.Verdict
		v.AllowLong = v.AllowLong && rec.Verdict.AllowLong
		v.AllowShort = v.AllowShort && rec.Verdict.AllowShort
		v.Ratio = min(v.Ratio, rec.Verdict.Ratio)
		v.Allow = (v.AllowLong || v.AllowShort) && v.Ratio > 0
		out.VisibleAtMS = max(out.VisibleAtMS, rec.VisibleAtMS)
		out.ExpiresAtMS = min(out.ExpiresAtMS, rec.ExpiresAtMS)
	}
	return out, PostureActive
}

// roomFor is the size a posture leaves to new positions of a side, or of both.
func roomFor(rec Record, side string) float64 {
	long, _ := rec.Verdict.Scale(SideLong)
	short, _ := rec.Verdict.Scale(SideShort)
	switch side {
	case SideLong:
		return long
	case SideShort:
		return short
	}
	return long + short
}
