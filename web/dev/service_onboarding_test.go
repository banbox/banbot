package dev

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/setup"
)

func TestOnboardingStatusAuthAndWorkspaceIsolation(t *testing.T) {
	const secret = "db-password-must-stay-private"
	args := &config.LoadOptions{Configs: config.ArrString{"original.yml"}, ConfigData: secret, TimeZone: "UTC"}
	server, err := NewDevServer(DevDeps{
		Data: &data.RuntimeDeps{
			Env: &rtenv.Env{Config: config.NewSpecWithDirs(&config.Config{
				Database: &config.DatabaseConfig{Url: secret},
			}, t.TempDir(), "")},
		},
		SetupOnly: true, SetupArgs: args,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Stop() })
	args.Configs[0] = "mutated.yml"
	if server.SetupArgs.Configs[0] != "original.yml" || server.SetupArgs.ConfigData != secret || server.SetupArgs.TimeZone != "UTC" {
		t.Fatal("setup arguments were not preserved independently of the caller")
	}
	q, conn, err := server.Conn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var latest int64
	for _, mode := range []string{"backtest", "backtest", "optimize"} {
		row, err := q.AddTask(context.Background(), ormu.AddTaskParams{Mode: mode, Config: secret, Status: ormu.BtStatusInit})
		if err != nil {
			t.Fatal(err)
		}
		if mode == "backtest" {
			latest = row.ID
		}
	}

	app := newWebApp()
	app.Use(webBasicAuth("test-password"))
	server.RegAPI(app.Group("/api/dev"))
	for _, authenticated := range []bool{false, true} {
		req := httptest.NewRequest(http.MethodGet, "/api/dev/onboarding/status", nil)
		if authenticated {
			req.SetBasicAuth("banbot", "test-password")
		}
		rsp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(rsp.Body)
		rsp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if !authenticated {
			if rsp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("unauthenticated status = %d", rsp.StatusCode)
			}
			continue
		}
		if rsp.StatusCode != http.StatusOK || strings.Contains(string(body), secret) || strings.Contains(string(body), server.DataDir()) {
			t.Fatal("invalid status response or disclosure of private data")
		}
		var status setup.OnboardingStatus
		if err := json.Unmarshal(body, &status); err != nil {
			t.Fatal(err)
		}
		if !status.SetupOnly || status.Code != http.StatusOK || status.Database != setup.OnboardingError ||
			status.DataDir != setup.OnboardingReady || status.MarketData != setup.OnboardingBlocked ||
			status.Backtest != setup.OnboardingReady || status.LatestBacktestID != latest {
			t.Fatalf("unexpected status: %+v", status)
		}
		other := newDevServer(DevDeps{Data: &data.RuntimeDeps{
			Env: &rtenv.Env{Config: config.NewSpecWithDirs(&config.Config{}, t.TempDir(), "")},
		}, SetupOnly: true})
		t.Cleanup(func() { other.Stop() })
		empty := other.deploy.SetupService().Onboarding(context.Background())
		if empty.WorkspaceID == status.WorkspaceID || empty.Backtest != setup.OnboardingMissing ||
			empty.LatestBacktestID != 0 || empty.Database != setup.OnboardingMissing {
			t.Fatalf("unexpected second workspace status: %+v", empty)
		}
		if _, err := os.Stat(other.PubDBPath()); !os.IsNotExist(err) {
			t.Fatal("status created a task database")
		}
	}
	req := httptest.NewRequest(http.MethodPost, "/api/dev/run_backtest", nil)
	req.SetBasicAuth("banbot", "test-password")
	rsp, testErr := app.Test(req, -1)
	if testErr != nil {
		t.Fatal(testErr)
	}
	defer rsp.Body.Close()
	if rsp.StatusCode != http.StatusNotFound {
		t.Fatalf("setup-only backtest submission status = %d", rsp.StatusCode)
	}
}
