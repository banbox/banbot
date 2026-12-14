package orders

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func journalOnDisk(t *testing.T, m *TSOrderMgr) HubOrderJournal {
	t.Helper()
	body, err := os.ReadFile(m.Config.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	var j HubOrderJournal
	if err = json.Unmarshal(body, &j); err != nil {
		t.Fatal(err)
	}
	return j
}

// A save writes only a journal that may have changed; every Lock marks it, LockClean does not, a failed save keeps
// the mark, and the file always holds the last marked state (what a crash between two ticks recovers).
func TestSaveLockedWritesOnlyAChangedJournal(t *testing.T) {
	m := hubProjectionTestManager(t)
	m.Mu.Lock()
	if err := m.saveLocked(); err != nil {
		t.Fatal(err)
	}
	m.Mu.Unlock()
	if m.JournalSaves() != 1 {
		t.Fatalf("first save: %d", m.JournalSaves())
	}
	// the section that saved may have mutated after its save, so the next save writes once more; then it is idle
	m.Mu.LockClean()
	err := m.saveLocked()
	m.Mu.Unlock()
	if err != nil || m.JournalSaves() != 2 {
		t.Fatalf("settling save: saves=%d err=%v", m.JournalSaves(), err)
	}
	info, _ := os.Stat(m.Config.StatePath)
	for i := 0; i < 50; i++ { // idle ticks: reads under LockClean, saves that find nothing to write
		m.Mu.LockClean()
		_ = len(m.Journal.Lots)
		err := m.saveLocked()
		m.Mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	}
	if m.JournalSaves() != 2 {
		t.Fatalf("idle saves wrote %d times", m.JournalSaves()-2)
	}
	if now, _ := os.Stat(m.Config.StatePath); !now.ModTime().Equal(info.ModTime()) {
		t.Fatal("the journal file was rewritten")
	}

	// a mutation, then the process dies before the next tick: the file has what the last save made durable
	m.Mu.Lock()
	m.Journal.Serial = 7
	m.Mu.Unlock()
	if got := journalOnDisk(t, m); got.Serial != 0 {
		t.Fatalf("an unsaved mutation reached the file: %d", got.Serial)
	}
	m.Mu.LockClean() // a later idle tick does not clear the mark
	err = m.saveLocked()
	m.Mu.Unlock()
	if err != nil || m.JournalSaves() != 3 || journalOnDisk(t, m).Serial != 7 {
		t.Fatalf("the marked journal was not persisted once: saves=%d err=%v", m.JournalSaves(), err)
	}

	// a mutation inside a clean-locked section that marks itself
	m.Mu.LockClean()
	m.Journal.Serial = 8
	m.markDirtyLocked()
	err = m.saveLocked()
	m.Mu.Unlock()
	if err != nil || m.JournalSaves() != 4 || journalOnDisk(t, m).Serial != 8 {
		t.Fatalf("a self-marked mutation: saves=%d err=%v", m.JournalSaves(), err)
	}
}

func TestFailedSaveKeepsTheJournalMarked(t *testing.T) {
	m := hubProjectionTestManager(t)
	blocker := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	good := m.Config.StatePath
	m.Config.StatePath = filepath.Join(blocker, "robot.json") // its directory cannot be created
	m.Mu.Lock()
	if err := m.saveLocked(); err == nil {
		t.Fatal("save into a file-as-directory succeeded")
	}
	m.Mu.Unlock()
	m.Config.StatePath = good
	m.Mu.LockClean()
	err := m.saveLocked()
	m.Mu.Unlock()
	if err != nil || m.JournalSaves() != 2 {
		t.Fatalf("the retry after a failed save was skipped: saves=%d err=%v", m.JournalSaves(), err)
	}
	if _, err = os.Stat(good); err != nil {
		t.Fatal(err)
	}
}

// The audit fails loudly on a mutation that skipped the mark.
func TestJournalAuditCatchesAnUnmarkedMutation(t *testing.T) {
	m := hubProjectionTestManager(t)
	m.EnableJournalAudit()
	m.Mu.Lock()
	if err := m.saveLocked(); err != nil {
		t.Fatal(err)
	}
	m.Mu.Unlock()
	m.Mu.LockClean() // the idle tick that settles the section above
	if err := m.saveLocked(); err != nil {
		t.Fatal(err)
	}
	m.Mu.Unlock()
	if err := m.AuditJournal(); err != nil {
		t.Fatal(err)
	}
	m.Mu.LockClean()
	m.Journal.Cursor = 99 // a mutation that forgot markDirtyLocked
	err := m.saveLocked()
	m.Mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err = m.AuditJournal(); err == nil || !strings.Contains(err.Error(), "without being marked") {
		t.Fatalf("the unmarked mutation was not caught: %v", err)
	}
}

// A section that saved and then mutated (without a mark) is still persisted by the next save.
func TestMutationAfterASaveInTheSameSectionIsNotLost(t *testing.T) {
	m := hubProjectionTestManager(t)
	m.EnableJournalAudit()
	m.Mu.Lock()
	if err := m.saveLocked(); err != nil {
		t.Fatal(err)
	}
	m.Journal.Serial = 5 // after the section's last save
	m.Mu.Unlock()
	m.Mu.LockClean()
	err := m.saveLocked()
	m.Mu.Unlock()
	if err != nil || journalOnDisk(t, m).Serial != 5 {
		t.Fatalf("the mutation after the save was skipped: %v", err)
	}
	if err = m.AuditJournal(); err != nil {
		t.Fatal(err)
	}
}

// Within a Lock section that already saved, a further save writes: the section may have mutated in between.
func TestSecondSaveInOneSectionWrites(t *testing.T) {
	m := hubProjectionTestManager(t)
	m.Mu.Lock()
	defer m.Mu.Unlock()
	if err := m.saveLocked(); err != nil {
		t.Fatal(err)
	}
	m.Journal.Serial = 3
	if err := m.saveLocked(); err != nil || m.JournalSaves() != 2 || journalOnDisk(t, m).Serial != 3 {
		t.Fatalf("the second save of a section was skipped: saves=%d err=%v", m.JournalSaves(), err)
	}
}
