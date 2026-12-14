package orders

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"go.uber.org/zap"
)

// journalDriftEvery bounds how often an idle poll re-marshals the journal to prove the "nothing changed" claim of
// saveIfChangedLocked. The marks are the fast path (an idle poll marshals nothing); this is the backstop that
// keeps a mutation which forgot its mark from leaving memory ahead of disk for longer than one interval. What the
// marks guard is only presentation state of the page-end settle (anything that is sent or delivered is persisted
// by saveLocked first), and the owner can derive it again, so a few seconds of lag is harmless while the cost of
// one marshal per idle tick is not: a check of a 200-lot journal costs about 0.4 ms and 3000 allocations, against an
// idle tick of about 0.2 ms and 700 allocations every 100 ms. Ten seconds amortises it to under 2% of the idle
// time and 5% of its allocations, and keeps the window far below any restart or operator timescale.
const journalDriftEvery = 10 * time.Second

// journalWitness remembers what the manager last made durable, to prove that skipping a save is sound.
type journalWitness struct {
	// last is the bytes of the last successful save (nil: nothing saved by this process yet, or the committer
	// persists nothing, as in a replay). Written under m.Mu.
	last []byte
	// next is the earliest time of the next backstop check; every and now are overridable by tests.
	next  time.Time
	every time.Duration
	now   func() time.Time
	// audit (tests): check the claim at every skipped save instead of at the bounded rate, and keep the first
	// violation for AuditJournal.
	audit bool
	err   error
}

func (m *TSOrderMgr) witnessClock() time.Time {
	if m.witness.now != nil {
		return m.witness.now()
	}
	return m.committer().now()
}

func (w *journalWitness) interval() time.Duration {
	if w.every > 0 {
		return w.every
	}
	return journalDriftEvery
}

// checkDriftLocked runs at every skipped page-end save (m.Mu held, poll goroutine). At the bounded rate it marshals
// the journal and compares it with the bytes last written. A difference means a mutation that did not mark the
// journal: it is logged once, naming the sections that differ, and persisted. A journal that equals the last
// write costs the marshal and a comparison, no file I/O.
func (m *TSOrderMgr) checkDriftLocked() error {
	w := &m.witness
	if w.last == nil {
		return nil
	}
	if !w.audit {
		now := m.witnessClock()
		if now.Before(w.next) {
			return nil
		}
		w.next = now.Add(w.interval())
	}
	body, err := json.Marshal(&m.Journal)
	if err != nil {
		return err
	}
	if bytes.Equal(body, w.last) {
		return nil
	}
	classes := journalDiffClasses(w.last, body)
	m.Deps.Logger().Error("hub journal changed without being marked: persisting it (a mutation of the settle path forgot markDirtyLocked)",
		zap.Strings("differs", classes), zap.String("path", m.Config.StatePath))
	if w.audit && w.err == nil {
		w.err = fmt.Errorf("biz: journal changed without being marked (a save was skipped): %s", firstDiff(w.last, body))
	}
	return m.saveLocked()
}

// journalDiffClasses names where two journal encodings differ: the top-level section, one level deeper for a
// section that holds objects (Lots[].Terminal is a field of some lot), with the number of entries concerned. It
// carries names only, never values, so it is safe to log. At most 12 classes are returned.
func journalDiffClasses(a, b []byte) []string {
	var sa, sb map[string]json.RawMessage
	if json.Unmarshal(a, &sa) != nil || json.Unmarshal(b, &sb) != nil {
		return []string{"(undecodable)"}
	}
	count := map[string]int{}
	for _, name := range unionKeys(sa, sb) {
		x, y := sa[name], sb[name]
		if bytes.Equal(x, y) {
			continue
		}
		var ea, eb map[string]json.RawMessage
		if json.Unmarshal(x, &ea) != nil || json.Unmarshal(y, &eb) != nil {
			count[name]++ // a scalar, a list, or a section that appeared or vanished
			continue
		}
		for _, key := range unionKeys(ea, eb) {
			if bytes.Equal(ea[key], eb[key]) {
				continue
			}
			var fa, fb map[string]json.RawMessage
			if json.Unmarshal(ea[key], &fa) != nil || json.Unmarshal(eb[key], &fb) != nil {
				count[name+"."+key]++ // a field of a record section (Admission.X), or an entry added or removed
				continue
			}
			for _, field := range unionKeys(fa, fb) {
				if !bytes.Equal(fa[field], fb[field]) {
					count[name+"[]."+field]++
				}
			}
		}
	}
	out := make([]string, 0, len(count))
	for class, n := range count {
		out = append(out, fmt.Sprintf("%s x%d", class, n))
	}
	sort.Strings(out)
	if len(out) > 12 {
		out = append(out[:12], fmt.Sprintf("... +%d more", len(out)-12))
	}
	return out
}

func unionKeys(a, b map[string]json.RawMessage) []string {
	keys := make([]string, 0, len(a)+len(b))
	for k := range a {
		keys = append(keys, k)
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			keys = append(keys, k)
		}
	}
	return keys
}

// EnableJournalAudit (tests) checks the skipped-save claim at every skipped save, from the baseline of the
// manager's last save. Prefer the WithJournalAudit option of NewTSOrderMgr, which audits the startup too.
func (m *TSOrderMgr) EnableJournalAudit() {
	m.Mu.Lock() // marks the journal changed: the next save is the baseline
	m.witness.audit = true
	m.Mu.Unlock()
}

// AuditJournal reports the first violation found since the audit was enabled: a skipped save over a changed
// journal, or a journal that is marked unchanged but differs from the persisted one right now.
func (m *TSOrderMgr) AuditJournal() error {
	m.Mu.LockClean()
	defer m.Mu.Unlock()
	w := &m.witness
	if !w.audit {
		return nil
	}
	if m.Mu.clean && !m.Mu.saved && w.last != nil && w.err == nil {
		body, err := json.Marshal(&m.Journal)
		if err != nil {
			return err
		}
		if !bytes.Equal(body, w.last) {
			w.err = fmt.Errorf("biz: journal changed without being marked (marked clean): %s", firstDiff(w.last, body))
		}
	}
	return w.err
}

func firstDiff(a, b []byte) string {
	i := 0
	for i < len(a) && i < len(b) && a[i] == b[i] {
		i++
	}
	lo := max(0, i-60)
	cut := func(x []byte) string { return string(x[lo:min(len(x), i+80)]) }
	return fmt.Sprintf("persisted ...%s | memory ...%s", cut(a), cut(b))
}
