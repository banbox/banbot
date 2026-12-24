package advice

import (
	"sync"
)

// AllInstruments is the instrument of a posture that covers every instrument of its policy.
const AllInstruments = "*"

type postureKey struct{ policy, instrument string }

func usablePosture(r Record) bool {
	return r.Kind == KindPosture && r.Status == StatusOK && r.VisibleAtMS > 0 && r.ExpiresAtMS > r.VisibleAtMS
}

// Timeline holds the current posture per policy and instrument. It is safe for concurrent use; the zero
// value is empty. Keep one per account.
type Timeline struct {
	mu     sync.RWMutex
	latest map[postureKey]Record
}

// Put publishes a posture, computed or pushed. Records without a usable verdict are ignored, so a failed
// round leaves the earlier posture to run out. A record older than the current one is ignored.
func (t *Timeline) Put(rec Record) {
	if !usablePosture(rec) {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.latest == nil {
		t.latest = map[postureKey]Record{}
	}
	key := postureKey{rec.Policy, rec.Instrument}
	if cur, ok := t.latest[key]; !ok || rec.VisibleAtMS >= cur.VisibleAtMS {
		t.latest[key] = rec
	}
}

// At returns the posture in force at nowMS. It reports false before a posture is visible and after it
// expires. When both the instrument and AllInstruments have one, the result allows only what both allow.
func (t *Timeline) At(policy, instrument string, nowMS int64) (Record, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return combinedPosture(instrument, func(ins string) (Record, bool) {
		rec, ok := t.latest[postureKey{policy, ins}]
		return rec, ok && rec.VisibleAtMS <= nowMS && nowMS < rec.ExpiresAtMS
	})
}

func combinedPosture(instrument string, find func(string) (Record, bool)) (Record, bool) {
	own, ok := find(instrument)
	if instrument == AllInstruments {
		return own, ok
	}
	all, allOK := find(AllInstruments)
	switch {
	case ok && allOK:
		return stricter(own, all), true
	case ok:
		return own, true
	case allOK:
		return all, true
	}
	return Record{}, false
}

// stricter returns the newer record with the verdict narrowed to what both allow.
func stricter(a, b Record) Record {
	if b.VisibleAtMS > a.VisibleAtMS {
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
