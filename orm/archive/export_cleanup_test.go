package archive

import (
	"os"
	"path/filepath"
	"testing"
)

// The leftover of a failed export must not make the next export refuse the folder, and files that were there
// before are kept.
func TestRemoveExportKeepsOnlyWhatWasThere(t *testing.T) {
	root := t.TempDir()
	write := func(path string) {
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	old := filepath.Join(root, "other.dat")
	write(old)
	write(filepath.Join(root, "exInfo1.dat"))
	write(filepath.Join(root, "kline1.dat"))
	removeExport(root, []string{old}, false)
	left, _ := filepath.Glob(filepath.Join(root, "*"))
	if HasExport(root) || len(left) != 1 || left[0] != old {
		t.Fatalf("left %v", left)
	}

	fresh := filepath.Join(root, "new")
	if err := os.Mkdir(fresh, 0o755); err != nil {
		t.Fatal(err)
	}
	write(filepath.Join(fresh, "exInfo1.dat"))
	removeExport(fresh, nil, true)
	if _, err := os.Stat(fresh); !os.IsNotExist(err) {
		t.Fatalf("created folder remains: %v", err)
	}
}
