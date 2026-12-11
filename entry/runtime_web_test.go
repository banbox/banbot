package entry

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/dev"
)

func TestMCPStartupRejectsMalformedConfiguration(t *testing.T) {
	cmd := NewRootCommand()
	cmd.SetArgs([]string{"mcp", "--datadir", t.TempDir(), "--config-data", "database: {", "--read-only"})
	cmd.SetIn(strings.NewReader(""))
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SilenceUsage = true
	err := cmd.ExecuteContext(t.Context())
	if err == nil || err.Error() != "MCP research configuration is invalid" {
		t.Fatalf("MCP startup error = %v", err)
	}
}

func TestDevWebStartupRecovery(t *testing.T) {
	t.Setenv("BanDataDir", t.TempDir())
	t.Setenv("BanStratDir", t.TempDir())
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	for _, test := range []struct {
		name string
		yaml string
	}{
		{name: "fresh workspace"},
		{name: "unreachable database", yaml: "markets: {crypto: {venue: binance, type: spot}}\nbase_currency: USDT\ntime_start: '20240101'\n" +
			"database: {db_type: timescale, url: 'postgres://user:private@" + address + "/db?sslmode=disable'}\n"},
		{name: "malformed configuration", yaml: "database: {"},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "workspace")
			server, cleanup, err := newDevWebServer(&dev.CmdArgs{DataDir: dir, ConfigData: test.yaml, TimeZone: "UTC"})
			if err != nil {
				t.Fatal(err)
			}
			defer server.Stop()
			if cleanup != nil {
				defer cleanup()
			}
			if server.Data.Core != nil || server.Data.Storage != nil || server.Data.Exchange != nil || server.Data.Markets.Len() != 0 ||
				server.DataDir() != dir || server.StrategyDir() != os.Getenv("BanStratDir") {
				t.Fatal("expected a config-only server with the CLI and environment directories")
			}
			if info, err := os.Stat(dir); err != nil || !info.IsDir() {
				t.Fatalf("workspace directory unavailable: %v", err)
			}
			if test.name == "fresh workspace" && server.Data.Config.View() == nil {
				t.Fatal("fresh workspace should expose an empty configuration")
			}
			if test.name == "unreachable database" {
				cfg := server.Data.Config.View()
				if cfg == nil || cfg.Database == nil || cfg.Markets["crypto"] == nil || cfg.Markets["crypto"].Venue != "binance" ||
					server.Data.Config.Location().String() != "UTC" {
					t.Fatal("failed startup discarded the effective configuration")
				}
			}
		})
	}
}
