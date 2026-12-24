package deploy

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/deploy"
	"golang.org/x/crypto/bcrypt"
)

// launchLog is where the stand-in robot (see TestMain) records that it was started.
const launchLog = "launches"

// deployConfirmFixture is a managed deployment server with a previewed paper run.
func deployConfirmFixture(t *testing.T) (*Handlers, *mcp.Registry, string) {
	t.Helper()
	dir := t.TempDir()
	hash, err := bcrypt.GenerateFromPassword([]byte("paper-dashboard"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("BANBOT_DEPLOY_TEST_HASH", string(hash))
	spec, configErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, Env: config.EnvExpandAll(), DataDir: dir, ConfigData: `
config_version: 2
time_start: "2024-01-01T00:00:00Z"
markets:
  crypto: {venue: demo, type: linear}
database:
  url: postgresql://user:pw@localhost/db
spider_addr: 127.0.0.1:19223
base_currency: USDT
wallet_amounts: {USDT: 1000}
pairs: ["BTC/USDT:USDT"]
accounts:
  paper:
    api_server:
      pwd_hash: "${BANBOT_DEPLOY_TEST_HASH}"
run_policy:
  - name: deploy-confirm
    run_timeframes: [1m]
`}, false)
	if configErr != nil {
		t.Fatal(configErr)
	}
	strat.RegisterStrategy("deploy-confirm", func(*config.RunPolicyConfig) *strat.TradeStrat { return &strat.TradeStrat{} })
	t.Cleanup(func() { engine.UnregisterStrategy("deploy-confirm") })
	s := newDevServer(testDeps{Data: &data.RuntimeDeps{Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, dir, dir)}}, DeploymentConfig: spec, InspectPaper: func(context.Context, *config.Spec, []string) []deploy.Check {
		return []deploy.Check{{Area: "data", Code: "deploy_database", Status: "pass"}}
	}})
	// The run copies the dashboard assets of the data directory.
	assets := filepath.Join(s.DataDir(), "uidist")
	if err := os.MkdirAll(assets, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, contents := range map[string]string{"index.html": "<html></html>", "version.txt": core.UIVersion} {
		if err := os.WriteFile(filepath.Join(assets, name), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s.EnableManaged()
	t.Cleanup(s.Close)
	s.McpWrites.Confirms.Enable()
	r := mcp.NewRegistry("test", "UTC")
	s.RegisterMCPDeployControls(r)
	revision, err := deploy.BinaryRevision()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	preview := deployCall(t, r, "preview_deploy", map[string]any{"source": "strategy", "strategy": "deploy-confirm",
		"revision": revision, "account": "paper", "port": port})
	if preview.Error != nil {
		t.Fatalf("preview: %+v", preview.Error)
	}
	id, _ := deployData(t, preview)["id"].(string)
	if id == "" || deployData(t, preview)["can_start"] != true {
		t.Fatalf("preview: %v", deployData(t, preview))
	}
	return s, r, id
}

func deployCall(t *testing.T, r *mcp.Registry, name string, args map[string]any) mcp.Result {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	return r.Call(t.Context(), mcp.Edit, name, raw)
}

func deployData(t *testing.T, result mcp.Result) map[string]any {
	t.Helper()
	raw, err := json.Marshal(result.Data)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("result is not an object: %s", raw)
	}
	return out
}

func approveDeploy(t *testing.T, s *Handlers, r *mcp.Registry, tool string, args map[string]any) {
	t.Helper()
	pending := deployCall(t, r, tool, args)
	if pending.Error != nil {
		t.Fatalf("%s: %+v", tool, pending.Error)
	}
	id, _ := deployData(t, pending)["confirm_id"].(string)
	if id == "" {
		t.Fatalf("%s ran without approval: %v", tool, deployData(t, pending))
	}
	args["confirm_id"] = id
	if result := deployCall(t, r, tool, args); result.Error == nil || !strings.Contains(result.Error.Reason, "not approved") {
		t.Fatalf("%s before approval: %+v", tool, result)
	}
	if err := s.McpWrites.Confirms.Decide(id, true); err != nil {
		t.Fatal(err)
	}
}

func launches(t *testing.T, s *Handlers) int {
	t.Helper()
	// The stand-in robot appends one line per start.
	var total int
	err := filepath.WalkDir(s.DataDir(), func(path string, entry os.DirEntry, err error) error {
		if err == nil && entry.Name() == launchLog {
			raw, readErr := os.ReadFile(path)
			total += strings.Count(string(raw), "\n")
			return readErr
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return total
}

func TestConfirmStartAndStopDeployRunOnce(t *testing.T) {
	s, r, id := deployConfirmFixture(t)
	start := map[string]any{"id": id, "idempotency_key": "start-1"}
	approveDeploy(t, s, r, "start_deploy", start)
	if _, err := s.deployment.Run(id); err == nil {
		t.Fatal("started before the approved call")
	}
	for range 2 {
		if result := deployCall(t, r, "start_deploy", start); result.Error != nil {
			t.Fatalf("start: %+v", result.Error)
		}
	}
	start["idempotency_key"] = "start-2"
	if result := deployCall(t, r, "start_deploy", start); result.Error == nil || result.Error.Code != mcp.CodeConflict {
		t.Fatalf("approval used twice: %+v", result)
	}
	waitFor(t, func() bool { return launches(t, s) == 1 })

	stop := map[string]any{"id": id, "idempotency_key": "stop-1"}
	approveDeploy(t, s, r, "stop_deploy", stop)
	if run, _ := s.deployment.Run(id); run.Status == "stopped" || run.Status == "stopping" {
		t.Fatalf("stopped before the approved call: %s", run.Status)
	}
	for range 2 {
		if result := deployCall(t, r, "stop_deploy", stop); result.Error != nil {
			t.Fatalf("stop: %+v", result.Error)
		}
	}
	stop["idempotency_key"] = "stop-2"
	if result := deployCall(t, r, "stop_deploy", stop); result.Error == nil || result.Error.Code != mcp.CodeConflict {
		t.Fatalf("approval used twice: %+v", result)
	}
	if n := launches(t, s); n != 1 {
		t.Fatalf("robot started %d times", n)
	}
}

func TestConfirmDeployTargetChanged(t *testing.T) {
	s, r, id := deployConfirmFixture(t)
	start := map[string]any{"id": id, "idempotency_key": "start-1"}
	approveDeploy(t, s, r, "start_deploy", start)
	// The person starts the run with the page button meanwhile.
	if _, err := s.deployment.Start(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if result := deployCall(t, r, "start_deploy", start); result.Error == nil || result.Error.Code != mcp.CodeConflict {
		t.Fatalf("start after the run changed: %+v", result)
	}
	waitFor(t, func() bool { return launches(t, s) == 1 })

	stop := map[string]any{"id": id, "idempotency_key": "stop-1"}
	approveDeploy(t, s, r, "stop_deploy", stop)
	if _, err := s.deployment.Stop(id); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		run, err := s.deployment.Run(id)
		return err == nil && run.Status != "starting" && run.Status != "stopping"
	})
	if result := deployCall(t, r, "stop_deploy", stop); result.Error == nil || result.Error.Code != mcp.CodeConflict {
		t.Fatalf("stop after the run changed: %+v", result)
	}
}

func waitFor(t *testing.T, done func() bool) {
	t.Helper()
	for range 500 {
		if done() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not reached")
}
