package editor

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
)

func TestEditorFileOperationsKeepDeployPrivate(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	private := filepath.Join(dataDir, "deploy")
	for _, dir := range []string{private, filepath.Join(root, "work"), filepath.Join(root, "target")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	s := newDevServer(testDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(nil, dataDir, root)},
	}})
	t.Cleanup(func() { s.Stop() })
	if err := os.Symlink("data/deploy", filepath.Join(root, "alias")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ op, path, target string }{
		{"newFile", "data/deploy", "config.yml"},
		{"newFolder", "alias", "nested"},
		{"delete", "data", ""},
		{"rename", "work", "data/deploy"},
		{"cut", "data", "target"},
		{"copy", "data", "target"},
		{"copy", "work", "alias"},
	} {
		btExtRequest(t, s, http.MethodPost, "file_op", map[string]string{"op": tc.op, "path": tc.path, "target": tc.target}, http.StatusForbidden, nil)
	}
	btExtRequest(t, s, http.MethodPost, "new_strat", map[string]string{"folder": "alias", "name": "Fixture"}, http.StatusForbidden, nil)
	btExtRequest(t, s, http.MethodPost, "file_op", map[string]string{"op": "newFile", "path": "work", "target": "example.txt"}, http.StatusOK, nil)
	btExtRequest(t, s, http.MethodPost, "file_op", map[string]string{"op": "copy", "path": "work", "target": "target"}, http.StatusOK, nil)
	if _, err := os.Stat(filepath.Join(root, "target", "work", "example.txt")); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(private); err != nil || len(entries) != 0 {
		t.Fatalf("private directory contains %v, err = %v", entries, err)
	}
}
