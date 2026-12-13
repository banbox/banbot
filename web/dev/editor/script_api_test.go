package editor

import (
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

func scriptREST(t *testing.T, app *fiber.App, method, path, body string) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req, 120000)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	out := map[string]any{}
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out
}

func TestScriptRESTLifecycle(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	app := fiber.New()
	op.Fiber(app.Group("/api/dev"), op.FiberOptions{Principal: testPrincipal}, s.ScriptOps()...)
	const base = "/api/dev/script"
	strat := `const meta = {name: 'strat', slot: 'strategy', capabilities: ['trade'], timeframes: ['1h']};
function onBar(ctx) {}`
	for name, src := range map[string]string{"plain": devScriptSource, "strat": strat} {
		if r := callMCP(t, mcpRegistry(s), 2, "put_script", map[string]any{"name": name, "source": src, "idempotency_key": "k-" + name}); r.Error != nil {
			t.Fatal(r.Error)
		}
	}
	if code, out := scriptREST(t, app, "GET", base+"/list", ""); code != 200 || len(out["data"].([]any)) != 2 {
		t.Fatalf("list %d %v", code, out)
	}
	if code, out := scriptREST(t, app, "GET", base+"/get?name=plain&version=1", ""); code != 200 || out["data"].(map[string]any)["source"] == "" {
		t.Fatalf("get %d %v", code, out)
	}
	if code, _ := scriptREST(t, app, "GET", base+"/get?name=zzz", ""); code != 404 {
		t.Fatalf("missing script status %d", code)
	}
	if code, out := scriptREST(t, app, "POST", base+"/run", `{"name":"plain","version":1}`); code != 200 || out["data"].(map[string]any)["dry_run"] != true {
		t.Fatalf("run %d %v", code, out)
	}
	if code, out := scriptREST(t, app, "POST", base+"/run", `{"source":"const meta = {","slot":"research"}`); code != 200 || out["error"] == nil || out["data"] != nil {
		t.Fatalf("run failure %d %v", code, out)
	}
	// Strategy activation needs confirmation; the REST caller must acknowledge it.
	_, pv := scriptREST(t, app, "POST", base+"/confirm_preview", `{"kind":"activate","name":"strat","version":1}`)
	if pv["data"].(map[string]any)["required"] != true {
		t.Fatalf("preview %v", pv)
	}
	if code, _ := scriptREST(t, app, "POST", base+"/activate", `{"name":"strat","version":1,"confirmed":false}`); code != 409 {
		t.Fatalf("unconfirmed activation status %d", code)
	}
	if code, out := scriptREST(t, app, "POST", base+"/activate", `{"name":"strat","version":1,"confirmed":true}`); code != 200 || out["data"].(map[string]any)["status"] != "activated" {
		t.Fatalf("activate %d %v", code, out)
	}
	if code, out := scriptREST(t, app, "POST", base+"/disable", `{"name":"strat","confirmed":true}`); code != 200 || out["data"].(map[string]any)["status"] != "disabled" {
		t.Fatalf("disable %d %v", code, out)
	}
	if code, out := scriptREST(t, app, "GET", base+"/history?name=strat", ""); code != 200 || len(out["data"].([]any)) != 1 {
		t.Fatalf("history %d %v", code, out)
	}
}
