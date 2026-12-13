package trader

import (
	"bufio"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz/orders"
)

func configureSignalLog(log *orders.BacktestSignalLog) func(*orders.SimBroker) {
	return func(manager *orders.SimBroker) {
		manager.SetBacktestSignalLog(log)
		manager.WalletDeps.Strategies.SetOrderRequestObserver(log.ObserveRequest)
	}
}

func signalLogForTest(tb testing.TB, dir string) *orders.BacktestSignalLog {
	tb.Helper()
	log, err := orders.OpenBacktestSignalLog(dir)
	if err != nil {
		tb.Fatal(err)
	}
	return log
}

func runSignalLogFixture(tb testing.TB, dir string, bars []blBar, dump bool) {
	tb.Helper()
	log := signalLogForTest(tb, dir)
	defer log.Close(false)
	blRun(tb, bars, dump, configureSignalLog(log))
	if err := log.Close(true); err != nil {
		tb.Fatal(err)
	}
}

func TestBacktestSignalLogPreservesExactFixture(t *testing.T) {
	dir := t.TempDir()
	log := signalLogForTest(t, dir)
	t.Cleanup(func() { _ = log.Close(false) })
	without := runCoreSignalsExact(t, nil)
	with := runCoreSignalsExact(t, configureSignalLog(log))
	if without != with {
		t.Fatal("enabling the signal log changed order or equity bytes")
	}
	if err := log.Close(true); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, orders.BacktestSignalsFile))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"kind":"signal"`) || !strings.Contains(string(data), `"kind":"fill"`) {
		t.Fatal("the fixed replay must exercise both layers")
	}
}

func TestBacktestSignalLogRecordsReplayOutcomes(t *testing.T) {
	setCoreSignalsBenchmarkOptions(t)
	dir := t.TempDir()
	runSignalLogFixture(t, dir, blGenBars(), false)
	file, err := os.Open(filepath.Join(dir, orders.BacktestSignalsFile))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	rows := bufio.NewScanner(file)
	if !rows.Scan() || rows.Text() != `{"version":1}` {
		t.Fatalf("version header: %q", rows.Text())
	}
	type orderLeg struct{ account, orderID, action string }
	fills := make(map[orderLeg]int64)
	var signals []orders.BacktestSignalRecord
	for rows.Scan() {
		var row orders.BacktestSignalRecord
		if err := json.Unmarshal(rows.Bytes(), &row); err != nil {
			t.Fatal(err)
		}
		switch row.Kind {
		case "signal":
			if row.BarMS <= 0 || row.TimeMS < row.BarMS || row.Direction == "" || row.Reason == "" {
				t.Fatalf("incomplete signal: %+v", row)
			}
			signals = append(signals, row)
		case "fill":
			if len(row.OrderIDs) != 1 || row.Price <= 0 || row.Amount <= 0 || row.TimeMS <= 0 {
				t.Fatalf("invalid fill: %+v", row)
			}
			fills[orderLeg{row.Account, row.OrderIDs[0], row.Action}] = row.TimeMS
		default:
			t.Fatalf("unexpected record: %+v", row)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	var acceptedEntry, acceptedExit, rejected, delayed, unfilled int
	for _, signal := range signals {
		if signal.Status == "rejected" {
			if signal.Rejection == "" {
				t.Fatalf("missing rejection: %+v", signal)
			}
			rejected++
			continue
		}
		if signal.Status != "accepted" || len(signal.OrderIDs) == 0 {
			t.Fatalf("invalid accepted signal: %+v", signal)
		}
		if signal.Action == "entry" {
			acceptedEntry++
		} else {
			acceptedExit++
		}
		for _, id := range signal.OrderIDs {
			filledAt := fills[orderLeg{signal.Account, id, signal.Action}]
			if filledAt == 0 {
				unfilled++
			} else if filledAt > signal.TimeMS {
				delayed++
			}
		}
	}
	if acceptedEntry == 0 || acceptedExit == 0 || rejected == 0 || delayed == 0 || unfilled == 0 {
		t.Fatalf("missing outcomes: entry=%d exit=%d rejected=%d delayed=%d unfilled=%d", acceptedEntry, acceptedExit, rejected, delayed, unfilled)
	}
}

func TestBacktestSignalLogDiscardsFailedOrAbortedWrite(t *testing.T) {
	for _, publish := range []bool{false, true} {
		dir := t.TempDir()
		log := signalLogForTest(t, dir)
		if publish {
			log.Write(orders.BacktestSignalRecord{Price: math.NaN()}, 0, nil)
		}
		if err := log.Close(publish); (err != nil) != publish {
			t.Fatalf("close(%t): %v", publish, err)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatalf("left a partial file: %v, %v", entries, err)
		}
	}
}

func TestBacktestSignalLogPreservesEscapedAndLongLabels(t *testing.T) {
	dir := t.TempDir()
	log := signalLogForTest(t, dir)
	t.Cleanup(func() { _ = log.Close(false) })
	tag := strings.Repeat("策略 \"exit\"\n", 300)
	log.Write(orders.BacktestSignalRecord{Kind: "signal", Reason: tag, Status: "accepted"}, 0, nil)
	log.Write(orders.BacktestSignalRecord{Kind: "signal", Reason: "next", Status: "accepted"}, 0, nil)
	if err := log.Close(true); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(filepath.Join(dir, orders.BacktestSignalsFile))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	var header struct{ Version int }
	if err := decoder.Decode(&header); err != nil || header.Version != orders.BacktestSignalsVersion {
		t.Fatalf("header = %+v, error = %v", header, err)
	}
	for _, want := range []string{tag, "next"} {
		var row orders.BacktestSignalRecord
		if err := decoder.Decode(&row); err != nil || row.Reason != want {
			t.Fatalf("reason %d bytes, want %d, error = %v", len(row.Reason), len(want), err)
		}
	}
}

func TestCoreSignalsFixtureEnabled(t *testing.T) {
	setCoreSignalsBenchmarkOptions(t)
	runSignalLogFixture(t, t.TempDir(), blGenBars(), true)
}

func BenchmarkCoreSignalsReplayEnabled(b *testing.B) {
	setCoreSignalsBenchmarkOptions(b)
	dir := b.TempDir()
	bars := blGenBars()
	for b.Loop() {
		runSignalLogFixture(b, dir, bars, false)
	}
	b.ReportMetric(float64(len(bars)), "bars/op")
}
