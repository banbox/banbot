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

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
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
	state.LogFile = path
	state.Logger = zap.New(zapcore.NewCore(zapcore.NewConsoleEncoder(zapcore.EncoderConfig{MessageKey: "msg"}), writer, zap.InfoLevel))
	server := newDevServer(DevDeps{Data: &data.RuntimeDeps{Core: state, Config: config.NewSnapshotWithDirs(nil, dir, "")}})
	t.Cleanup(server.Stop)
	if err := server.collectBtResults(); err != nil {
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
		Data  string `json:"data"`
		Start *int64 `json:"start"`
		Msg   string `json:"msg"`
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || result.Data != string(content) || result.Start == nil || *result.Start != 0 {
		t.Fatalf("GET /api/dev/logs: status=%d, data=%q, start=%v, msg=%q", response.StatusCode, result.Data, result.Start, result.Msg)
	}
}

func TestNewDevServerWithDepsRequiresSnapshotDirectory(t *testing.T) {
	if _, err := NewDevServer(DevDeps{}); err == nil {
		t.Fatal("missing snapshot directory was accepted")
	}
	server := newDevServer(DevDeps{Data: &data.RuntimeDeps{Config: config.NewSnapshotWithDirs(nil, t.TempDir(), "")}})
	if server.DataDir() == "" {
		t.Fatal("server did not retain its snapshot directory")
	}
}

func TestDevServerDataForUsesAlternateRuntime(t *testing.T) {
	primarySymbols := orm.NewSymbolStateWithIdentity("primary", "spot")
	if err := primarySymbols.SetExSymbols([]*orm.ExSymbol{{ID: 1, Exchange: "primary", Market: "spot", Symbol: "BTC/USDT"}}); err != nil {
		t.Fatal(err)
	}
	alternateSymbols := orm.NewSymbolStateWithIdentity("alternate", "linear")
	if err := alternateSymbols.SetExSymbols([]*orm.ExSymbol{{ID: 2, Exchange: "alternate", Market: "linear", Symbol: "ETH/USDT:USDT"}}); err != nil {
		t.Fatal(err)
	}
	primary := &data.RuntimeDeps{ExchangeName: "primary", MarketType: "spot", Symbols: primarySymbols}
	alternate := &data.RuntimeDeps{ExchangeName: "alternate", MarketType: "linear", Symbols: alternateSymbols}
	called := false
	cleaned := false
	server := newDevServer(DevDeps{Data: primary, RuntimeFor: func(_ context.Context, name, market string) (*data.RuntimeDeps, func(), *errs.Error) {
		called = name == "alternate" && market == "linear"
		return alternate, func() { cleaned = true }, nil
	}})
	got, cleanup, err := server.dataFor(context.Background(), "alternate", "linear")
	if err != nil {
		t.Fatal(err)
	}
	cleanup()
	if !called || got != alternate {
		t.Fatal("alternate runtime was not selected")
	}
	if !cleaned || got.Symbols.GetSymbolByID(1) != nil || primary.Symbols.GetSymbolByID(2) != nil {
		t.Fatal("alternate runtime state was shared with the primary runtime")
	}
}

func TestDevServerDataForRejectsMismatchedRuntime(t *testing.T) {
	primary := &data.RuntimeDeps{ExchangeName: "primary", MarketType: "spot", Symbols: orm.NewSymbolStateWithIdentity("primary", "spot")}
	wrong := &data.RuntimeDeps{ExchangeName: "wrong", MarketType: "linear", Symbols: orm.NewSymbolStateWithIdentity("wrong", "linear")}
	cleaned := false
	server := newDevServer(DevDeps{Data: primary, RuntimeFor: func(context.Context, string, string) (*data.RuntimeDeps, func(), *errs.Error) {
		return wrong, func() { cleaned = true }, nil
	}})

	got, cleanup, err := server.dataFor(context.Background(), "alternate", "linear")
	if err == nil {
		t.Fatal("mismatched runtime identity was accepted")
	}
	if got != nil || cleanup != nil {
		t.Fatalf("mismatched runtime returned deps=%#v cleanup=%v", got, cleanup != nil)
	}
	if !cleaned {
		t.Fatal("mismatched runtime was not cleaned up")
	}
}
