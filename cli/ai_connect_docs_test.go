package cli

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
)

var shBlock = regexp.MustCompile("(?s)```sh\n(.*?)```")

func aiConnectCommands(t *testing.T, lang string) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "bandoc", lang, "advanced", "ai_connect.md"))
	if err != nil {
		t.Fatal(err)
	}
	var commands []string
	for _, block := range shBlock.FindAllStringSubmatch(string(raw), -1) {
		commands = append(commands, strings.Split(strings.TrimSpace(block[1]), "\n")...)
	}
	return commands
}

// Every command of the "connect an AI client" page runs as written against a temporary workspace; only `trade`,
// which needs an exchange, is checked for its flags alone. The robot the page talks to is a stand-in serving the
// public ping, the pairing exchange and an MCP endpoint.
func TestAIConnectPageCommands(t *testing.T) {
	commands := aiConnectCommands(t, "en-US")
	if other := aiConnectCommands(t, "zh-CN"); !slices.Equal(commands, other) {
		t.Fatalf("the two languages differ:\n%q\n%q", commands, other)
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("BANBOT_MCP_HOME", filepath.Join(home, ".banbot", "mcp"))
	t.Setenv("CODEX_HOME", "")
	t.Setenv("BanStratDir", "")
	t.Setenv("BanDataDir", "")
	dataDir := filepath.Join(home, "banbot-paper")
	store, err := pairing.OpenStore(connect.StorePath(dataDir), pairing.Policy{})
	if err != nil {
		t.Fatal(err)
	}
	reg := mcp.NewRegistry("banbot-live", "UTC")
	mcp.Register(reg, "get_kb", "read", mcp.Read, func(context.Context, struct{}, *mcp.Source) (any, error) { return "ok", nil })
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"status":"pong"}`)) })
	mux.Handle("/api/connect/exchange", store.ExchangeHandler())
	mux.Handle("/", reg.LocalHTTPWithTokens(mcp.Trade, "", nil, func(secret string) (mcp.Level, bool) {
		tok, err := store.Verify(secret)
		return mcp.Level(tok.Level), err == nil
	}))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ran := map[string]bool{}
	for _, line := range commands {
		line = strings.NewReplacer("~/banbot-paper", dataDir, "http://127.0.0.1:8001", srv.URL).Replace(line)
		if strings.Contains(line, "<code>") {
			code, err := store.NewCode(pairing.Creator{Name: "ban", Human: true, MaxLevel: pairing.LevelTrade},
				pairing.Spec{Level: pairing.LevelTrade, Audience: pairing.AudienceLive, Scope: []string{"default"}},
				pairing.Connection{ServerName: "banbot-live-default", URL: srv.URL + "/api/mcp", Account: "default"})
			if err != nil {
				t.Fatal(err)
			}
			line = strings.Replace(line, "<code>", code.Value, 1)
		}
		args := strings.Fields(line)
		if args[0] != "bot" {
			t.Fatalf("not a bot command: %q", line)
		}
		root := NewApp().NewRootCommand()
		var out bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&out)
		if args[1] == "trade" {
			cmd, rest, err := root.Find(args[1:])
			if err == nil {
				err = cmd.ParseFlags(rest)
			}
			if err != nil || cmd.Name() != "trade" {
				t.Fatalf("%q: %v", line, err)
			}
			continue
		}
		root.SetArgs(args[1:])
		if err := root.Execute(); err != nil {
			t.Fatalf("%q: %v\n%s", line, err, out.String())
		}
		ran[args[1]+" "+args[2]] = true
		if strings.Contains(line, "mcp status") && !strings.Contains(out.String(), "Expected trade: works") {
			t.Fatalf("%q:\n%s", line, out.String())
		}
	}
	for _, want := range []string{"init --datadir", "mcp setup", "mcp connect", "mcp status"} {
		if !ran[want] {
			t.Errorf("the page no longer runs %q", want)
		}
	}
}
