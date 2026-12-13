package data

import (
	"fmt"
	"github.com/banbox/banbot/web/workspace/devapi"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/dev/common"

	"github.com/banbox/banbot/web/base"
	wdata "github.com/banbox/banbot/web/workspace/data"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banexg"
)

func writePaletteFile(t *testing.T, root, name string) {
	t.Helper()
	path := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("package demo"), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestPaletteSourcesAndLiteralSearch(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	for _, name := range []string{
		"trend/Signal.go", "trend/Signal_test.go", "trend/Signal.yml",
		".hidden/Signal.go", "vendor/Signal.go", "testdata/Signal.go",
		"@trend/Signal.go", "$trend/Signal.go", "main.go",
	} {
		writePaletteFile(t, root, name)
	}
	writePaletteFile(t, outside, "Signal.go")
	for link, target := range map[string]string{
		"SignalLink.go": filepath.Join(outside, "Signal.go"),
		"linked":        outside,
	} {
		if err := os.Symlink(target, filepath.Join(root, link)); err != nil {
			t.Fatal(err)
		}
	}
	symbols := catalog.NewCatalog()
	if err := symbols.CacheChecked(&orm.Instrument{ID: 307, Symbol: "SIGNAL/USDT", Base: "SIGNAL", Quote: "USDT", Scope: "binance", Kind: orm.KindSpot}); err != nil {
		t.Fatal(err)
	}
	s := newServer(&data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, t.TempDir(), root), Symbols: symbols},
	})
	bindLabelledMarket(s, "crypto", fakeVenue("binance", banexg.MarketSpot))
	t.Cleanup(func() { s.Stop() })
	q, conn, err := s.Conn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	tasks := make(map[string]string)
	for kind, mode := range map[string]string{"Backtest": "backtest", "Download": common.McpDownloadMode, "Optimize": common.OptimizeMode, "Hidden": "inner"} {
		task, err := q.AddTask(t.Context(), ormu.AddTaskParams{
			Mode: mode, Path: "/private/signal", Args: "secret args", Config: "secret config",
			Strats: "secret strategy", Note: "secret note", Pairs: "secret pair", Info: "secret info",
		})
		if err != nil {
			t.Fatal(err)
		}
		tasks[kind] = strconv.FormatInt(task.ID, 10)
	}

	check := func(query string, want ...map[string]any) {
		t.Helper()
		var got struct {
			Data    []map[string]any `json:"data"`
			Partial *bool            `json:"partial"`
		}
		btExtRequest(t, s, http.MethodGet, "palette?q="+url.QueryEscape(query), nil, http.StatusOK, &got)
		if got.Partial == nil || *got.Partial || got.Data == nil || (len(got.Data)+len(want) > 0 && !reflect.DeepEqual(got.Data, want)) {
			t.Fatalf("query %q: got %+v, want %v with partial=false", query, got, want)
		}
	}
	check(" SiGNaL ",
		map[string]any{"kind": "strategy", "label": "Signal.go", "path": "trend/Signal.go"},
		map[string]any{"kind": "symbol", "label": "SIGNAL/USDT", "id": "307", "venue": "binance", "market": "crypto"},
	)
	for _, item := range []struct{ kind, label, taskKey, zh string }{
		{"backtest", "Backtest", "Backtest", "回测"},
		{"download", "Download", "Download", "下载"},
		{"optimize", "Optimization", "Optimize", "优化"},
	} {
		id := tasks[item.taskKey]
		want := map[string]any{"kind": item.kind, "id": id, "label": item.label + " #" + id}
		check(item.label, want)
		check(item.zh+" #"+id, want)
	}
	check("#"+tasks["Backtest"], map[string]any{"kind": "backtest", "id": tasks["Backtest"], "label": "Backtest #" + tasks["Backtest"]})
	for _, query := range []string{
		"", "   ", "#" + tasks["Hidden"], "secret", "main.go", "../" + filepath.Base(outside) + "/Signal.go",
		filepath.Join(outside, "Signal.go"), "' OR 1=1 --", "%", "_", "$(" + "printf Signal" + ")",
	} {
		check(query)
	}
	check(strings.Repeat("数", base.PaletteQueryRunes))
	btExtRequest(t, s, http.MethodGet, "palette?q="+strings.Repeat("a", base.PaletteQueryRunes+1), nil, http.StatusBadRequest, nil)
}

func TestPalettePartialAndBounded(t *testing.T) {
	root := t.TempDir()
	for i := range wdata.PaletteLimit + 2 {
		writePaletteFile(t, root, fmt.Sprintf("trend/Signal%d.go", i))
	}
	// The configured data directory is a regular file, so the task DB is unavailable.
	brokenDataDir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(brokenDataDir, nil, 0600); err != nil {
		t.Fatal(err)
	}
	s := newServer(&data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, brokenDataDir, root), Symbols: catalog.NewCatalog()},
	})
	t.Cleanup(func() { s.Stop() })
	var got base.PaletteOut
	btExtRequest(t, s, http.MethodGet, "palette?q=signal", nil, http.StatusOK, &got)
	if !got.Partial || len(got.Data) != wdata.PaletteLimit {
		t.Fatalf("got %+v, want %d strategies with partial=true", got, wdata.PaletteLimit)
	}
	for _, result := range got.Data {
		if result.Kind != "strategy" || !strings.HasPrefix(result.Path, "trend/") {
			t.Fatalf("unexpected result %+v", result)
		}
	}
}

func TestPaletteWorkspaceAuth(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	for _, tc := range []struct {
		host, password, user, supplied string
		status                         int
	}{
		{"127.0.0.1", "", "", "", http.StatusOK},
		{"127.0.0.1", "secret", "", "", http.StatusUnauthorized},
		{"0.0.0.0", "secret", "", "", http.StatusUnauthorized},
		{"0.0.0.0", "secret", "other", "secret", http.StatusUnauthorized},
		{"0.0.0.0", "secret", "banbot", "incorrect", http.StatusUnauthorized},
		{"0.0.0.0", "secret", "banbot", "secret", http.StatusOK},
	} {
		if err := devapi.ValidateWebAuth(tc.host, tc.password); err != nil {
			t.Fatal(err)
		}
		app := newWebApp()
		if tc.password != "" {
			app.Use(webBasicAuth(tc.password))
		}
		regAPI(s, app.Group("/api/dev"))
		req := httptest.NewRequest(http.MethodGet, "/api/dev/palette?q=", nil)
		if tc.user != "" {
			req.SetBasicAuth(tc.user, tc.supplied)
		}
		rsp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		rsp.Body.Close()
		if rsp.StatusCode != tc.status {
			t.Errorf("host %q user %q: status = %d, want %d", tc.host, tc.user, rsp.StatusCode, tc.status)
		}
		if tc.status == http.StatusUnauthorized && rsp.Header.Get("WWW-Authenticate") == "" {
			t.Error("missing Basic Auth challenge")
		}
	}
	if err := devapi.ValidateWebAuth("0.0.0.0", ""); err == nil {
		t.Fatal("public workspace can listen without a password")
	}
}
