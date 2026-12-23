package editor

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// The strategy project (BanStratDir) need not be the working directory of the server.
func TestGoBuildCompilesTheGivenProject(t *testing.T) {
	t.Setenv("GOPROXY", "off") // no dependencies and no reachability probe
	t.Setenv("GOWORK", "off")
	dir := t.TempDir()
	for name, body := range map[string]string{"go.mod": "module demo\n\ngo 1.22\n", "main.go": "package main\n\nfunc main() {}\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	out := filepath.Join(t.TempDir(), "demo")
	if log, err := GoBuild(context.Background(), dir, out, runtime.GOOS, runtime.GOARCH); err != nil {
		t.Fatalf("%v: %s", err, log)
	}
	if _, err := os.Stat(out); err != nil {
		t.Fatal(err)
	}
}
