package orders

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// journalAudit is the test-only proof that skipping a save is sound: it keeps the bytes of the last persisted
// journal and, whenever a save is skipped because the journal is believed unchanged, checks that claim against
// the in-memory journal. A journal mutation that forgot to mark the journal changed fails loudly there.
type journalAudit struct {
	last []byte
	err  error
}

// EnableJournalAudit turns the skipped-save check on. The next save records the baseline.
func (m *TSOrderMgr) EnableJournalAudit() {
	m.Mu.Lock() // marks the journal changed: the next save is the baseline
	m.audit = &journalAudit{}
	m.Mu.Unlock()
}

// auditRecordLocked remembers what the save about to happen persists.
func (m *TSOrderMgr) auditRecordLocked() {
	body, err := json.Marshal(&m.Journal)
	if err != nil {
		m.audit.err = err
		return
	}
	m.audit.last = body
}

// auditCleanLocked runs at every skipped save (m.Mu held).
func (m *TSOrderMgr) auditCleanLocked() {
	a := m.audit
	if a == nil || a.err != nil || a.last == nil {
		return
	}
	body, err := json.Marshal(&m.Journal)
	if err != nil {
		a.err = err
		return
	}
	if !bytes.Equal(body, a.last) {
		a.err = fmt.Errorf("biz: journal changed without being marked (a save was skipped): %s", firstDiff(a.last, body))
		m.Deps.Logger().Error(a.err.Error())
	}
}

// AuditJournal reports the first violation found since EnableJournalAudit: a skipped save over a changed journal,
// or a journal that is marked unchanged but differs from the persisted one right now.
func (m *TSOrderMgr) AuditJournal() error {
	m.Mu.LockClean()
	defer m.Mu.Unlock()
	if m.audit == nil {
		return nil
	}
	if m.Mu.clean {
		m.auditCleanLocked()
	}
	return m.audit.err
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
