package storage

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

// With only --datadir (BanDataDir unset) the QuestDB start paths and the kline insert-lock root must not
// depend on the environment: the former uses the directory it is given, the latter the Storage coordination root.
func TestDataDirFlagOnlyWithoutEnvironment(t *testing.T) {
	t.Setenv("BanDataDir", "")
	dir := t.TempDir()
	if _, qdbDir := qdbPaths(dir); qdbDir != filepath.Join(dir, "qdbdata") {
		t.Fatalf("qdbPaths data dir = %q, want it below the flag directory %q", qdbDir, dir)
	}
	if err := startLocalQuestDB(&config.DatabaseConfig{}, 0, ""); err == nil || !strings.Contains(err.Error(), "data directory") {
		t.Fatalf("startLocalQuestDB without a data directory = %v, want an explicit data directory error", err)
	}
	st := &Storage{IdentityKey: "flag-only-identity"}
	q := NewWithStorage(nil, st)
	want := filepath.Join(st.ProcessLockRoot(), "kline_insert")
	if got := q.InsertLockRoot(); got != want || got == "kline_insert" {
		t.Fatalf("InsertLockRoot = %q, want %q", got, want)
	}
	if got := (&Queries{}).InsertLockRoot(); got != "" {
		t.Fatalf("storage-less InsertLockRoot = %q, want empty (no lock)", got)
	}
}
