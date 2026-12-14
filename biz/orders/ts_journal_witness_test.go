package orders

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// witnessJournal fills the journal with n realistic lots (an entry payload, totals, strategy info) and saves it,
// so the witness holds the baseline.
func witnessJournal(t testing.TB, m *TSOrderMgr, n int) {
	t.Helper()
	payload, _ := json.Marshal(TimeSeriesEntryPayload{QuantitySteps: 10, SID: 1})
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("lot-%d", i)
		key := hubLotKey("a", ledger.VirtualLotID(id))
		m.Journal.Lots[key] = &HubProjectedLot{
			Record:    exacct.TimeSeriesProjectionRecord{TimeSeriesLotKey: exacct.TimeSeriesLotKey{Strategy: "a", Lot: ledger.VirtualLotID(id)}, Metadata: exacct.TimeSeriesMetadata{OrderID: int64(i), StrategyName: "ts", Symbol: "BTC", TimeFrame: "1m", Payload: payload}},
			LotTotals: LotTotals{Entered: 10, Fees: dnum.RequireFromString("0.5")}, EntryCost: dnum.NewFromInt(1000), StratInfo: map[string]any{"k": "v", "n": 1.5},
		}
		m.Journal.FillTotals[id] = hubFillTotal{Steps: 5, Cost: dnum.NewFromInt(500)}
	}
	m.Mu.Lock()
	err := m.saveLocked()
	m.Mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	m.Mu.LockClean() // settles the section above: from here the idle skip applies
	err = m.saveIfChangedLocked()
	m.Mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
}

// witnessClock is a manual clock of the backstop.
type witnessClock struct{ t time.Time }

func (c *witnessClock) now() time.Time { return c.t }

func witnessManager(t *testing.T) (*TSOrderMgr, *observer.ObservedLogs, *witnessClock) {
	t.Helper()
	m := hubProjectionTestManager(t)
	core0, logs := observer.New(zap.ErrorLevel)
	m.Deps.Core = core.NewStateWith(core.WithLogger(zap.New(core0)))
	clock := &witnessClock{t: time.Unix(1000, 0)}
	m.witness.now, m.witness.every = clock.now, 5*time.Second // (a short interval of the test; production: journalDriftEvery)
	witnessJournal(t, m, 3)
	return m, logs, clock
}

func idleSave(t *testing.T, m *TSOrderMgr) {
	t.Helper()
	m.Mu.LockClean()
	err := m.saveIfChangedLocked()
	m.Mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
}

// An unchanged journal costs no write however often the backstop looks; a mutation without a mark is found at the
// next check after the interval, persisted, and logged once with the section class that differs.
func TestBackstopPersistsAnUnmarkedMutationOnceAndLogsIt(t *testing.T) {
	m, logs, clock := witnessManager(t)
	saves := m.JournalSaves()
	for i := 0; i < 20; i++ { // many idle ticks over several intervals
		clock.t = clock.t.Add(time.Second)
		idleSave(t, m)
	}
	if m.JournalSaves() != saves || logs.Len() != 0 {
		t.Fatalf("an unchanged journal was written (%d) or reported (%d)", m.JournalSaves()-saves, logs.Len())
	}

	clock.t = clock.t.Add(6 * time.Second)
	idleSave(t, m) // a check that finds nothing: the next one is due in 5 s
	// the test hook: a mutation of a settle-path field that forgets its mark
	m.Mu.LockClean()
	for _, lot := range m.Journal.Lots {
		lot.Terminal = true
		break
	}
	m.Mu.Unlock()
	clock.t = clock.t.Add(time.Second)
	idleSave(t, m) // inside the interval of the previous check: not looked at yet
	if m.JournalSaves() != saves {
		t.Fatal("the backstop ran again before its interval")
	}
	clock.t = clock.t.Add(5 * time.Second)
	idleSave(t, m)
	if m.JournalSaves() != saves+1 {
		t.Fatalf("the unmarked mutation was not persisted within the interval: %d saves", m.JournalSaves()-saves)
	}
	got := journalOnDisk(t, m)
	terminals := 0
	for _, lot := range got.Lots {
		if lot.Terminal {
			terminals++
		}
	}
	if terminals != 1 {
		t.Fatalf("the file does not hold the mutation: %d terminal lots", terminals)
	}
	if logs.Len() != 1 || !strings.Contains(logs.All()[0].Message, "without being marked") {
		t.Fatalf("expected one error log, got %v", logs.All())
	}
	if f := logs.All()[0].ContextMap()["differs"]; fmt.Sprint(f) != "[Lots[].Terminal x1]" {
		t.Fatalf("the log does not name the field class: %v", f)
	}
	for i := 0; i < 20; i++ { // repaired: nothing more to write or to say
		clock.t = clock.t.Add(6 * time.Second)
		idleSave(t, m)
	}
	if m.JournalSaves() != saves+1 || logs.Len() != 1 {
		t.Fatalf("the repair repeated: saves=%d logs=%d", m.JournalSaves()-saves, logs.Len())
	}
}

// A failed save does not move the baseline: the bytes recorded are those of the last save that succeeded.
func TestBackstopBaselineIsTheLastSuccessfulSave(t *testing.T) {
	m, logs, clock := witnessManager(t)
	good := m.Config.StatePath
	m.Config.StatePath = good + "/blocked/robot.json" // the journal file is a file, so this directory cannot exist
	before := append([]byte(nil), m.witness.last...)
	m.Mu.Lock()
	m.Journal.Serial = 11
	err := m.saveLocked()
	m.Mu.Unlock()
	if err == nil {
		t.Fatal("save into a file-as-directory succeeded")
	}
	if string(m.witness.last) != string(before) {
		t.Fatal("a failed save moved the baseline")
	}
	m.Config.StatePath = good
	clock.t = clock.t.Add(time.Hour)
	idleSave(t, m) // marked by the failed Lock section: written, not reported as a missed mark
	if journalOnDisk(t, m).Serial != 11 || logs.Len() != 0 {
		t.Fatalf("serial=%d logs=%d", journalOnDisk(t, m).Serial, logs.Len())
	}
}

// The classes carry names and counts, never values.
func TestJournalDiffClassesNameSectionsWithoutValues(t *testing.T) {
	a := []byte(`{"Cursor":1,"Lots":{"x":{"Terminal":false,"Secret":"s1"},"y":{"Terminal":false}},"Admission":{"Open":1}}`)
	b := []byte(`{"Cursor":2,"Lots":{"x":{"Terminal":true,"Secret":"s2"},"y":{"Terminal":true}},"Admission":{"Open":2}}`)
	got := strings.Join(journalDiffClasses(a, b), "|")
	if got != "Admission.Open x1|Cursor x1|Lots[].Secret x1|Lots[].Terminal x2" {
		t.Fatal(got)
	}
	if strings.Contains(got, "s1") || strings.Contains(got, "s2") {
		t.Fatal("a value leaked into the classes")
	}
}

func benchWitness(b *testing.B, lots int, check bool) {
	m := hubProjectionTestManager(b)
	m.Config.StatePath = b.TempDir() + "/robot.json"
	witnessJournal(b, m, lots)
	if !check {
		m.witness.every = time.Hour
		m.witness.next = time.Now().Add(time.Hour)
	} else {
		m.witness.audit = true // every call checks
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Mu.LockClean()
		if err := m.saveIfChangedLocked(); err != nil {
			b.Fatal(err)
		}
		m.Mu.Unlock()
	}
}

// BenchmarkSkippedSave: the idle skip between checks (what almost every tick costs) and the check itself.
func BenchmarkSkippedSave(b *testing.B) {
	b.Run("between_checks_200_lots", func(b *testing.B) { benchWitness(b, 200, false) })
	b.Run("check_200_lots", func(b *testing.B) { benchWitness(b, 200, true) })
}
