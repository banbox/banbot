package dev

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestDevLogsAPIUsesRuntimeLogFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "web.log")
	writer, closeWriter, err := zap.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeWriter)
	state, stateErr := core.NewState(context.Background())
	if stateErr != nil {
		t.Fatal(stateErr)
	}
	t.Cleanup(state.Stop)
	state.SetLogFile(path)
	state.SetLogger(zap.New(zapcore.NewCore(zapcore.NewConsoleEncoder(zapcore.EncoderConfig{MessageKey: "msg"}), writer, zap.InfoLevel)))
	server := newDevServer(DevDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Config: config.NewSnapshotWithDirs(nil, dir, "")},
	}})
	t.Cleanup(server.Stop)
	if err := server.backtest.CollectBtResults(); err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(content), "collect backtest tasks") {
		t.Fatalf("startup log missing from %s: %q", path, content)
	}
	app := newWebApp()
	server.RegAPI(app.Group("/api/dev"))
	response, err := app.Test(httptest.NewRequest(http.MethodGet, "/api/dev/logs", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var result struct {
		Data       string `json:"data"`
		NextCursor string `json:"next_cursor"`
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || result.Data != string(content) || result.NextCursor != "" {
		t.Fatalf("GET /api/dev/logs: status=%d, data=%q, cursor=%q", response.StatusCode, result.Data, result.NextCursor)
	}
}

func TestNewDevServerWithDepsRequiresSnapshotDirectory(t *testing.T) {
	if _, err := NewDevServer(DevDeps{}); err == nil {
		t.Fatal("missing snapshot directory was accepted")
	}
	server := newDevServer(DevDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(nil, t.TempDir(), "")},
	}})
	if server.DataDir() == "" {
		t.Fatal("server did not retain its snapshot directory")
	}
}
