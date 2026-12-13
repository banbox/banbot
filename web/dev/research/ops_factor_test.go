package research

import (
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/workspace/devapi"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/dev/common"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

func TestFactorCatalogAndMCPMatch(t *testing.T) {
	catalog := common.StrategyCatalog().FactorStrategies
	if len(catalog) == 0 {
		t.Fatal("missing factor strategies")
	}
	registry := mcpRegistry(&Handlers{})
	for _, want := range catalog {
		for _, args := range []devapi.McpStrategyArgs{{Name: want.ID}, {Name: want.Name, Engine: config.EngineFactor}} {
			got := callMCP(t, registry, mcp.Read, "get_strategy_params", args)
			wantJSON, _ := json.Marshal(want)
			var wantAny any
			_ = json.Unmarshal(wantJSON, &wantAny)
			if got.Error != nil || !reflect.DeepEqual(got.Data, wantAny) {
				t.Fatalf("get_strategy_params(%+v) = %+v, want %+v", args, got, want)
			}
		}
	}
}

func TestFactorWorkbenchCompilerDiagnostics(t *testing.T) {
	app := fiber.New()
	op.Fiber(app, op.FiberOptions{Principal: base.OwnerPrincipal}, (&Handlers{}).factorAuthOps()[0])
	spec := "schema_version: 1\ntimeframe: 1h\nbindings: {close: {source: kline, timeframe: 1h}}\n"
	for _, tc := range []struct {
		raw    string
		status int
		want   string
	}{
		{spec + "outputs: {score: close.close}", 200, `"inputs":`},
		{spec + "outputs: {score: bad_function(close.close)}", 400, "outputs.score"},
		{spec + "outputs: {score: close.close}\n---\nextra: ignored", 400, "one YAML document"},
	} {
		req := httptest.NewRequest(http.MethodPost, "/factor_validate", strings.NewReader(fmt.Sprintf(`{"spec":%q}`, tc.raw)))
		req.Header.Set("Content-Type", "application/json")
		resp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != tc.status || !strings.Contains(string(body), tc.want) {
			t.Fatalf("got %d %s, want %d %q", resp.StatusCode, body, tc.status, tc.want)
		}
	}
}

func TestFactorResearchAccessAndArtifactPaging(t *testing.T) {
	dir := t.TempDir()
	server := newDevServer(testDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, dir, "")},
	}})
	defer server.Stop()
	app := fiber.New()
	app.Use(webBasicAuth("test-password"))
	server.RegFactorResearchAPI(app)
	request := func(method, path, origin string, auth bool, status int) {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		if auth {
			req.SetBasicAuth("banbot", "test-password")
		}
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		resp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != status {
			t.Fatalf("%s %s status %d, want %d", method, path, resp.StatusCode, status)
		}
	}
	request(http.MethodGet, "/factor_research", "", false, 401)
	request(http.MethodPost, "/factor_validate", "", false, 401)
	request(http.MethodPost, "/factor_research", "", true, 403)
	server.factorResearch.Enabled = true
	request(http.MethodPost, "/factor_research", "http://different-origin", true, 403)
	request(http.MethodGet, "/factor_research/id?id=../../outside", "", true, 400)
	request(http.MethodGet, "/factor_research/artifact?kind=../../outside", "", true, 400)
	request(http.MethodGet, "/factor_research/artifact?kind=panel&offset=-1", "", true, 400)

	id := "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	run := filepath.Join(dir, "factor-research", id)
	if err := os.MkdirAll(run, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(run, "status.json"), []byte(`{"id":"`+id+`","status":"done"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(run, "status.json"), filepath.Join(run, "output.jsonl")); err != nil {
		t.Fatal(err)
	}
	request(http.MethodGet, "/factor_research/artifact?kind=panel&id="+id, "", true, 404)
	openApp := fiber.New()
	server.RegFactorResearchAPI(openApp)
	for _, route := range []string{"/factor_research", "/factor_research/id?id=" + id} {
		resp, err := openApp.Test(httptest.NewRequest(http.MethodGet, route, nil), -1)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != 403 {
			t.Fatalf("accepted an unprotected developer server: %d", resp.StatusCode)
		}
	}
}

func TestFactorDraftHTTPAddsPolicyAndRespectsClearedOverlay(t *testing.T) {
	app := fiber.New()
	op.Fiber(app, op.FiberOptions{Principal: base.OwnerPrincipal}, (&Handlers{}).factorParamsOp())
	body := map[string]any{
		"configs": map[string]string{
			"@config.yml":       "run_policy: [{engine: factor, name: momentum-vol}]",
			"@config.local.yml": "run_policy: null",
		},
		"definition": "momentum-vol",
		"paths":      []string{"@config.yml", "@config.local.yml"},
	}
	status, result, err := editorRequest(app, http.MethodPost, "/factor_params_draft", body)
	if err != nil || status != http.StatusOK {
		t.Fatalf("status=%d result=%v err=%v", status, result, err)
	}
	data := result
	if data["path"] != "@config.local.yml" || len(data["policies"].([]any)) != 1 {
		t.Fatalf("wrong configuration layer: %v", data)
	}
	if text := data["config"].(string); !strings.Contains(text, "name: momentum-vol") || strings.Contains(text, "params:") {
		t.Fatalf("defaults were written to the YAML: %s", text)
	}
}
