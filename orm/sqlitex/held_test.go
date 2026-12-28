package sqlitex

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// The report is about a handle nobody closed in time, not about a pool connection being occupied.
func TestLongOpenHandleIsReportedAsSuch(t *testing.T) {
	obs, logs := observer.New(zapcore.ErrorLevel)
	old := log.L()
	log.ReplaceGlobals(zap.New(obs), &log.ZapProperties{Core: obs, Level: zap.NewAtomicLevelAt(zap.ErrorLevel)})
	defer log.ReplaceGlobals(old, &log.ZapProperties{Core: old.Core(), Level: zap.NewAtomicLevelAt(zap.InfoLevel)})

	reg := NewRegistry()
	defer reg.Close()
	src := &Source{Name: "held", Schema: "CREATE TABLE IF NOT EXISTS t(id INTEGER)", Probe: "t"}
	db, err := reg.Open(context.Background(), src, filepath.Join(t.TempDir(), "held.db"), true, 20)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for deadline := time.Now().Add(5 * time.Second); logs.Len() == 0 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	if got := logs.All(); len(got) != 1 || got[0].Message != "SQLite handle open longer than timeout" {
		t.Fatalf("logged %+v", got)
	}
}
