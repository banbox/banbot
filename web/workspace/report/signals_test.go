package report

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/orm/ormu"
)

const signalsHeader = "{\"version\":1}\n"

func writeSignals(t *testing.T, l Layout, dir, contents string) {
	t.Helper()
	path := filepath.Join(l.BacktestDir, dir)
	if err := os.MkdirAll(path, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, orders.BacktestSignalsFile), []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestSignalsBoundedScan(t *testing.T) {
	l := Layout{BacktestDir: t.TempDir()}
	task := &ormu.Task{Path: "sparse", Status: ormu.BtStatusDone}
	nonmatch := `{"kind":"signal","symbol":"other","reason":"` + strings.Repeat("x", 9000) + "\"}\n"
	count := signalsScanBytes/len(nonmatch) + 10
	match := `{"kind":"fill","symbol":"target","time_ms":50}`
	writeSignals(t, l, task.Path, signalsHeader+strings.Repeat(nonmatch, count)+match)
	q := SignalQuery{Symbol: "target"}
	first, err := l.Signals(t.Context(), task, q)
	want := int64(len(signalsHeader) + signalsScanBytes/len(nonmatch)*len(nonmatch))
	if err != nil || !first.Available || first.Items == nil || len(first.Items) != 0 || first.Next != want {
		t.Fatalf("bounded sparse page = %+v, %v, want next %d", first, err, want)
	}
	q.Offset = first.Next
	last, err := l.Signals(t.Context(), task, q)
	if err != nil || len(last.Items) != 1 || last.Items[0].Symbol != "target" || last.Next != 0 {
		t.Fatalf("resumed sparse page = %+v, %v", last, err)
	}

	writeSignals(t, l, task.Path, signalsHeader+strings.Repeat(match+"\n", 501))
	first, err = l.Signals(t.Context(), task, SignalQuery{Limit: 99999})
	if err != nil || len(first.Items) != SignalPageMax || first.Next == 0 {
		t.Fatalf("count-capped page contains %d records, next %d, error %v", len(first.Items), first.Next, err)
	}
}

func TestSignalsRejectsInvalidQueries(t *testing.T) {
	l := Layout{BacktestDir: t.TempDir()}
	task := &ormu.Task{Path: "bad", Status: ormu.BtStatusDone}
	writeSignals(t, l, task.Path, signalsHeader+`{"kind":"signal"}`+"\n")
	for name, q := range map[string]SignalQuery{
		"inverted window": {StartMS: 2, EndMS: 1},
		"negative end":    {EndMS: -1},
		"negative limit":  {Limit: -1},
		"mid-line offset": {Offset: 16},
		"past the end":    {Offset: 9999},
	} {
		var invalid *ArgError
		if _, err := l.Signals(t.Context(), task, q); !asArgError(err, &invalid) {
			t.Fatalf("%s: err = %v, want ArgError", name, err)
		}
	}
}

func TestSignalsRejectsReportSymlinkEscape(t *testing.T) {
	l := Layout{BacktestDir: t.TempDir()}
	task := &ormu.Task{Path: "symlink", Status: ormu.BtStatusDone}
	writeSignals(t, l, task.Path, signalsHeader)
	outside := filepath.Join(t.TempDir(), orders.BacktestSignalsFile)
	if err := os.WriteFile(outside, []byte(signalsHeader), 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(l.BacktestDir, task.Path, orders.BacktestSignalsFile)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, path); err != nil {
		t.Fatal(err)
	}
	if page, err := l.Signals(t.Context(), task, SignalQuery{}); err == nil {
		t.Fatalf("symlink escape returned %+v without error", page)
	}
}
