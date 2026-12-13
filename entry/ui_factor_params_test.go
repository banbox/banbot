package entry

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	datasource "github.com/banbox/banbot/data/source"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/dev"
	"github.com/gofiber/fiber/v2"
)

func TestFactorFormSubmissionMatchesCLI(t *testing.T) {
	dir, path := factorYAMLFixture(t)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	state, stateErr := core.NewState(context.Background())
	if stateErr != nil {
		t.Fatal(stateErr)
	}
	t.Cleanup(state.Stop)
	server, serverErr := dev.NewDevServer(dev.DevDeps{
		Data: &data.RuntimeDeps{
			Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, dir, ""), Core: state, Clock: btime.NewClockState(false, time.UTC), Storage: &storage.Storage{}, Symbols: &catalog.Catalog{}, Markets: exgmarket.MarketsOf(&mixedReplayExchange{})},

			Catalog: &datasource.DataSourceCatalog{},
		},
		BacktestPreflight: ValidateBacktestRunSpec,
		InspectBacktest:   InspectBacktestRunSpec,
	})
	if serverErr != nil {
		t.Fatal(serverErr)
	}
	t.Cleanup(server.Stop)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	server.RegAPI(app.Group("/api/dev"))
	post := func(route string, body any) (int, []byte) {
		t.Helper()
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, "/api/dev/"+route, bytes.NewReader(data))
		request.Header.Set("Content-Type", "application/json")
		response, err := app.Test(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		reply, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		return response.StatusCode, reply
	}

	const key = "@config.yml"
	for _, window := range []int{1, 3} {
		input := map[string]any{"configs": map[string]string{key: string(raw)}, "paths": []string{key}}
		status, body := post("factor_params_draft", map[string]any{
			"configs": input["configs"], "paths": input["paths"],
			"index": 0, "changes": map[string]any{"window": window, "panel": "none"},
		})
		var draft struct{ Config string }
		if status != http.StatusOK || json.Unmarshal(body, &draft) != nil || draft.Config == "" {
			t.Fatalf("draft window=%d status=%d body=%s", window, status, body)
		}
		if err := os.WriteFile(path, []byte(draft.Config), 0600); err != nil {
			t.Fatal(err)
		}
		input["configs"] = map[string]string{key: draft.Config}
		status, body = post("run_backtest", input)
		cliErr := runExplicitBackTest(RunOptions{Process: Process{Load: config.LoadOptions{Configs: config.ArrString{path}, NoDefault: true}}, Out: t.TempDir()})
		if window == 1 {
			const diagnostic = "invalid momentum/volatility parameters"
			if status < 400 || !strings.Contains(string(body), diagnostic) || cliErr == nil || !strings.Contains(cliErr.Error(), diagnostic) {
				t.Fatalf("invalid window: HTTP %d %s, CLI %v", status, body, cliErr)
			}
		} else if status != http.StatusOK || cliErr != nil {
			t.Fatalf("valid window: HTTP %d %s, CLI %v", status, body, cliErr)
		}
	}
}
