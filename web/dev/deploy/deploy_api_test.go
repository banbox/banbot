package deploy

import (
	"context"
	"encoding/json"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banbot/web/base"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/op"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/workspace/deploy"
	"github.com/gofiber/fiber/v2"
	"golang.org/x/crypto/bcrypt"
)

func TestDeployWizardAuthenticationAndReview(t *testing.T) {
	dir := t.TempDir()
	hash, err := bcrypt.GenerateFromPassword([]byte("paper-dashboard"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("BANBOT_DEPLOY_TEST_HASH", string(hash))
	baseSpec, configErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, Env: config.EnvExpandAll(), DataDir: dir, ConfigData: `
config_version: 2
time_start: "2024-01-01T00:00:00Z"
markets:
  crypto: {venue: demo, type: linear}
database:
  url: postgresql://user:private-database@localhost/db
spider_addr: 127.0.0.1:19223
base_currency: USDT
wallet_amounts: {USDT: 1000}
pairs: ["BTC/USDT:USDT"]
execution:
  hub_socket: ./hub.sock
  funding_policy: explicit-zero
accounts:
  paper:
    api_server:
      pwd_hash: "${BANBOT_DEPLOY_TEST_HASH}"
  live:
    funding_policy: required-stream
    venue: demo
    prod: {api_key: private-venue-key, api_secret: private-venue-secret}
run_policy:
  - name: deploy-test
    run_timeframes: [1m]
    params: {period: 7}
`}, false)
	if configErr != nil {
		t.Fatal(configErr)
	}
	strat.RegisterStrategy("deploy-test", func(*config.RunPolicyConfig) *strat.TradeStrat { return &strat.TradeStrat{} })
	t.Cleanup(func() { engine.UnregisterStrategy("deploy-test") })
	s := newDevServer(testDeps{DeploymentConfig: baseSpec, InspectPaper: func(_ context.Context, spec *config.Spec, accounts []string) []deploy.Check {
		u := spec.View()
		if u.Env != "dry_run" || u.SpiderAddr != "127.0.0.1:19223" ||
			!slices.Equal(accounts, []string{"paper"}) || len(u.Accounts) != 1 || u.Accounts["paper"] == nil ||
			u.Policies[0].Account != "paper" || u.Policies[0].Params["period"] != 7 ||
			u.Accounts["paper"].APIServer.Role != "read" || u.Accounts["paper"].APIServer.PasswordHash != string(hash) {
			t.Errorf("launch spec was not isolated to paper")
		}
		return []deploy.Check{{Area: "data", Code: "deploy_database", Status: "fail"}}
	}})
	s.deployment.Enabled = true
	s.deployment.Runs.Revision = "sha256:previous-build"
	optionsApp := fiber.New()
	op.Fiber(optionsApp, op.FiberOptions{Principal: base.OwnerPrincipal}, s.DeployOps()[0])
	stale, err := optionsApp.Test(httptest.NewRequest(http.MethodGet, "/deploy/options", nil), -1)
	if err != nil {
		t.Fatal(err)
	}
	stale.Body.Close()
	if stale.StatusCode != http.StatusConflict {
		t.Fatalf("deployment options after rebuild = %d, want conflict", stale.StatusCode)
	}
	revision, err := deploy.BinaryRevision()
	if err != nil {
		t.Fatal(err)
	}
	s.deployment.Runs.Revision = revision
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(webBasicAuth("dev-secret"))
	s.RegDeployAPI(app.Group("/api/dev"))
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- app.Listener(listener) }()
	t.Cleanup(func() {
		if err := app.ShutdownWithTimeout(time.Second); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	origin := "http://" + listener.Addr().String()
	client := &http.Client{Timeout: 5 * time.Second}
	request := func(path, payload, host, from string, auth bool, want int) []byte {
		t.Helper()
		method := http.MethodGet
		if payload != "" {
			method = http.MethodPost
		}
		req, err := http.NewRequest(method, origin+"/api/dev/deploy/"+path, strings.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		if auth {
			req.SetBasicAuth("banbot", "dev-secret")
		}
		req.Host = host
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", from)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		result, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != want {
			t.Fatalf("%s got %d, want %d (%v): %s", path, resp.StatusCode, want, err, result)
		}
		return result
	}
	request("options", "", "", "", false, 401)
	request("options", "", "rebinding.example", "", true, 403)
	request("start", `{"id":"a"}`, "", "https://cross-site.example", true, 403)
	options := request("options", "", "", "", true, 200)
	if !strings.Contains(string(options), `"paper_accounts":["paper"]`) || !strings.Contains(string(options), `"live_accounts":["live"]`) {
		t.Fatalf("unexpected account projection: %s", options)
	}
	request("preview", `{"source":"strategy","account":"paper; id","port":8808}`, "", origin, true, 400)
	request("preview", `{"source":"strategy","account":"live","port":8808}`, "", origin, true, 403)
	request("preview", `{"source":"trial","account":"paper","task_id":1,"trial":"../../outside","port":8808}`, "", origin, true, 422)
	request("start", `{"id":"../../outside","args":["--config=/tmp/exploit"]}`, "", origin, true, 400)
	request("run?id=../../outside", "", "", "", true, 404)
	body, err := json.Marshal(deploy.Request{Source: "strategy", Strategy: "deploy-test", Revision: revision, Port: listener.Addr().(*net.TCPAddr).Port, Account: "paper"})
	if err != nil {
		t.Fatal(err)
	}
	var preview deploy.Preview
	response := request("preview", string(body), "", origin, true, 200)
	if err := json.Unmarshal(response, &preview); err != nil || preview.ID == "" || preview.CanStart ||
		!strings.Contains(preview.Config, "env: dry_run") {
		t.Fatalf("unexpected preview: %s (%v)", response, err)
	}
	id := preview.ID
	request("start", `{"id":"`+id+`"}`, "", origin, true, 409)
	request("live-preview", `{"id":"`+id+`","account":"paper","env":"prod"}`, "", origin, true, 403)
	review := request("live-preview", `{"id":"`+id+`","account":"live","env":"prod"}`, "", origin, true, 200)
	for _, secret := range []string{"private-database", "private-venue-key", "private-venue-secret", string(hash)} {
		if strings.Contains(string(response), secret) || strings.Contains(string(review), secret) {
			t.Fatalf("preview leaked a credential")
		}
	}
	for _, marker := range []string{"required-stream", "deploy_live_audit_review", "deploy_live_permission_review"} {
		if !strings.Contains(string(review), marker) {
			t.Errorf("review missing %q: %s", marker, review)
		}
	}
}

func TestDeployConfigCannotBeReadThroughEditor(t *testing.T) {
	dataDir := t.TempDir()
	privateDir := filepath.Join(dataDir, "deploy", "runs", "test")
	if err := os.MkdirAll(privateDir, 0700); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(privateDir, "config.yml")
	if err := os.WriteFile(configPath, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(configPath, filepath.Join(dataDir, "alias")); err != nil {
		t.Fatal(err)
	}
	s := newDevServer(testDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, dataDir, "", time.UTC)},
	}})
	for _, path := range []string{"$/deploy/runs/test/config.yml", "$/alias"} {
		if _, err := s.Project().ReadText(path); err == nil {
			t.Errorf("editor allowed private path %s", path)
		}
	}
}
