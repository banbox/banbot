package catalog

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
)

func TestRecoveryFilePublishReplaceAndResync(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "recovery.json")
	for _, payload := range [][]byte{[]byte("old"), []byte("new complete snapshot")} {
		file, err := os.CreateTemp(root, "recovery-")
		if err != nil {
			t.Fatal(err)
		}
		if err := storage.WriteAndSyncExSymbolRecoveryFile(storage.RecoverySync{}, file, payload); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		if err := qdbx.PublishRecoveryFile(file.Name(), target); err != nil {
			t.Fatal(err)
		}
		if err := qdbx.SyncDirectory(root); err != nil {
			t.Fatal(err)
		}
		if err := syncExistingExSymbolRecoveryFile(storage.RecoverySync{}, target); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(target)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("published payload %q: %v", got, err)
		}
	}
	if err := qdbx.SyncDirectory(target); err == nil {
		t.Fatal("regular file accepted as recovery directory")
	}
	if err := qdbx.SyncDirectory(filepath.Join(root, "missing")); err == nil {
		t.Fatal("missing recovery directory accepted")
	}
}
