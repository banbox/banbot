package mcp

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry/datadir"
	_ "github.com/banbox/banbot/strat/examples"
	"golang.org/x/crypto/bcrypt"
)

const testPassword = "a-long-test-password"

func hashOf(password string) string {
	raw, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func testLoginHash() string { return hashOf(testPassword) }

// workspace is a data directory as `bot init` writes it.
func workspace(t *testing.T) string {
	t.Helper()
	t.Setenv("BanStratDir", "")
	dir := t.TempDir()
	sample, ok := datadir.PickSample(func(name string) bool { return name == "examples:ma_cross" })
	if !ok {
		t.Fatal("no sample")
	}
	if err := datadir.InitDataDirWith(dir, &sample, testLoginHash()); err != nil {
		t.Fatal(err)
	}
	return dir
}

func edit(t *testing.T, dir, name, old, new string) {
	t.Helper()
	path := filepath.Join(dir, name)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), old) {
		t.Fatalf("%s lacks %q", name, old)
	}
	if err := os.WriteFile(path, []byte(strings.Replace(string(raw), old, new, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func exitCode(err error) int {
	var exit cmdkit.QueryExit
	if errors.As(err, &exit) {
		return exit.Code
	}
	if err != nil {
		return 1
	}
	return 0
}

func report(t *testing.T, dir string, args ...string) (*accessReport, int) {
	t.Helper()
	out, _, err := runMCPCommand(t, append([]string{"status", "--datadir", dir, "--json"}, args...)...)
	var wire struct{ Data *accessReport }
	if jsonErr := json.Unmarshal([]byte(out), &wire); jsonErr != nil || wire.Data == nil {
		t.Fatalf("status: %v %v %s", err, jsonErr, out)
	}
	return wire.Data, exitCode(err)
}

func TestStatusOfAFreshWorkspaceNamesWhatIsMissing(t *testing.T) {
	dir := workspace(t)
	out, _, err := runMCPCommand(t, "status", "--datadir", dir, "--expect", "trade")
	if exitCode(err) != 2 {
		t.Fatalf("exit %v\n%s", err, out)
	}
	for _, want := range []string{"Environment: dry_run (paper trading)", "MCP: off, level read", "api_server.enable is false",
		"approvals.enable is false", "Paired keys: none", "Expected trade: CANNOT work"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "123456789") {
		t.Error("status printed the jwt secret")
	}
	if _, err := os.Stat(filepath.Join(dir, "mcp")); !os.IsNotExist(err) {
		t.Error("status created the key store")
	}
}

func TestStatusChecksARunningRobot(t *testing.T) {
	dir := workspace(t)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"status":"pong"}`)) })
	srv := httptest.NewServer(mux)
	defer srv.Close()
	r, _ := report(t, dir, "--url", srv.URL)
	if !r.Live.Running || r.Live.MCPMounted {
		t.Fatalf("live: %+v", r.Live)
	}
	mux.HandleFunc("POST /api/connect/exchange", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadRequest) })
	if r, _ = report(t, dir, "--url", srv.URL); !r.Live.MCPMounted {
		t.Fatalf("live with MCP: %+v", r.Live)
	}
}
