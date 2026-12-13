package runtime

import (
	"strings"
	"testing"

	ormStorage "github.com/banbox/banbot/orm/storage"
)

func TestResolveStorageNamespace(t *testing.T) {
	t.Run("private namespace without storage or directory", func(t *testing.T) {
		got, err := resolveStorageNamespace(Options{}, nil, 7)
		if err != nil || got != "runtime:7" {
			t.Fatalf("got %q %v", got, err)
		}
	})
	t.Run("data dir namespace", func(t *testing.T) {
		got, err := resolveStorageNamespace(Options{DataDir: "/tmp/x"}, nil, 1)
		if err != nil || !strings.HasPrefix(got, "data-dir:") {
			t.Fatalf("got %q %v", got, err)
		}
	})
	t.Run("storage identity wins", func(t *testing.T) {
		st := ormStorage.NewStorage(nil, true, "database:first")
		got, err := resolveStorageNamespace(Options{Storage: st, DataDir: "/tmp/x"}, nil, 1)
		if err != nil || got != "database:first" {
			t.Fatalf("got %q %v", got, err)
		}
	})
	t.Run("explicit namespace must match storage", func(t *testing.T) {
		st := ormStorage.NewStorage(nil, true, "database:first")
		if _, err := resolveStorageNamespace(Options{Storage: st, StorageNamespace: "other"}, nil, 1); err == nil {
			t.Fatal("mismatch must be rejected")
		}
		if _, err := resolveStorageNamespace(Options{Storage: st, StorageNamespace: "database:first"}, nil, 1); err != nil {
			t.Fatalf("matching identity rejected: %v", err)
		}
	})
}
