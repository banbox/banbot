package storage

import (
	"path/filepath"
	"testing"
)

func TestCanonicalDatabaseIdentityNormalizesLoopbackHosts(t *testing.T) {
	dataDir := t.TempDir()
	urls := []string{
		"postgresql://user:pass@localhost:8812/qdb",
		"postgresql://user:pass@127.0.0.1:8812/qdb",
		"postgresql://user:pass@[::1]:8812/qdb",
	}
	want := "database:<loopback>:8812/qdb|qdbdata:" + AbsoluteStoragePath(filepath.Join(dataDir, "qdbdata"))
	for _, rawURL := range urls {
		if got := CanonicalDatabaseIdentity(rawURL, dataDir); got != want {
			t.Fatalf("CanonicalDatabaseIdentity(%q) = %q, want %q", rawURL, got, want)
		}
	}
}
