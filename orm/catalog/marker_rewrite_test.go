package catalog

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
)

// Both marker kinds (exsymbol recovery, shared SID reservations) shrink through one routine: verified rows go,
// unresolved ones stay on disk, and a conflicting or absent request touches nothing (the marker is the only
// recovery information of a QuestDB write whose visibility timed out).
func TestRewriteMarkerWithoutRows(t *testing.T) {
	row := func(id int32, symbol string) ExSymbolRecoveryRow {
		return ExSymbolRecoveryRow{Instrument: orm.Instrument{ID: id, Scope: "binance", Symbol: symbol, Kind: orm.KindSpot}}
	}
	write := func(t *testing.T, rows ...ExSymbolRecoveryRow) (string, storage.RecoverySync) {
		t.Helper()
		dir := t.TempDir()
		path := filepath.Join(dir, "marker.json")
		rs := storage.RecoverySync{}
		if _, err := persistExSymbolRecoveryMarkerWithTempPrefix(rs, dir, path, exSymbolRecoveryMarker{Version: exSymbolRecoveryVersion, CreatedAt: time.Now().UTC(), Rows: rows}, "t-"); err != nil {
			t.Fatal(err)
		}
		return path, rs
	}
	marker := func(t *testing.T, path string) exSymbolRecoveryMarker {
		t.Helper()
		m, err := readPendingExSymbolMarker(path)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}

	t.Run("partial removal keeps the unresolved rows", func(t *testing.T) {
		path, rs := write(t, row(1, "A/USDT"), row(2, "B/USDT"))
		m := marker(t, path)
		if err := rewriteMarkerWithoutRows(rs, path, m, []ExSymbolRecoveryRow{row(1, "A/USDT")}, "exsymbol recovery marker", "t-"); err != nil {
			t.Fatal(err)
		}
		if got := marker(t, path).Rows; len(got) != 1 || got[0].Symbol != "B/USDT" {
			t.Fatalf("remaining rows = %+v", got)
		}
	})
	t.Run("removing every row deletes the file", func(t *testing.T) {
		path, rs := write(t, row(1, "A/USDT"))
		if err := rewriteMarkerWithoutRows(rs, path, marker(t, path), []ExSymbolRecoveryRow{row(1, "A/USDT")}, "x", "t-"); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("marker still present: %v", err)
		}
	})
	t.Run("conflicting metadata and absent rows leave the marker alone", func(t *testing.T) {
		path, rs := write(t, row(1, "A/USDT"))
		before, _ := os.ReadFile(path)
		err := rewriteMarkerWithoutRows(rs, path, marker(t, path), []ExSymbolRecoveryRow{row(9, "A/USDT")}, "shared SID reservation marker", "t-")
		if err == nil || !strings.Contains(err.Error(), "shared SID reservation marker "+path+" has conflicting metadata") {
			t.Fatalf("conflict error = %v", err)
		}
		err = rewriteMarkerWithoutRows(rs, path, marker(t, path), []ExSymbolRecoveryRow{row(1, "Z/USDT")}, "exsymbol recovery marker", "t-")
		if err == nil || !strings.Contains(err.Error(), "exsymbol recovery marker "+path+" does not contain requested rows") {
			t.Fatalf("absent error = %v", err)
		}
		if after, _ := os.ReadFile(path); string(after) != string(before) {
			t.Fatal("a rejected request must not rewrite the marker")
		}
	})
}
