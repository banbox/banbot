package op

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

type testDeps struct{ prefix string }

type listIn struct {
	Symbol string `json:"symbol" query:"symbol" validate:"required,symbol" jsonschema:"Symbol such as BTC/USDT:USDT"`
	TF     string `json:"timeframe" query:"tf" validate:"required,tf"`
	Limit  int    `json:"limit,omitempty" query:"limit"`
	Mode   string `json:"mode,omitempty" query:"mode" validate:"omitempty,oneof=a b"`
}

type listOut struct {
	Items []string `json:"items"`
	Who   string   `json:"who"`
}

type setIn struct {
	Name string `json:"name" validate:"required,max=8"`
}

func testOps() []Op {
	list := Operation[testDeps, listIn, listOut]{
		Meta: Meta{Name: "list_things", Summary: "List things", Path: "/things", Level: Read, Exposure: ExposeGateway | ExposeLocal,
			Paging: &Paging{Max: 50, Default: 10}},
		Handle: func(ctx context.Context, d testDeps, in listIn) (listOut, error) {
			who := ""
			if p, ok := PrincipalFrom(ctx); ok {
				who = p.User
			}
			return listOut{Items: []string{d.prefix + in.Symbol}, Who: who}, nil
		},
	}
	set := Operation[testDeps, setIn, struct{}]{
		Meta:   Meta{Name: "set_thing", Summary: "Set a thing", Method: "POST", Path: "/thing", Level: Operate, Idempotent: true},
		Handle: func(context.Context, testDeps, setIn) (struct{}, error) { return struct{}{}, nil },
	}
	fail := Operation[testDeps, struct{}, struct{}]{
		Meta: Meta{Name: "fail_thing", Summary: "Always fails", Path: "/fail"},
		Handle: func(context.Context, testDeps, struct{}) (struct{}, error) {
			return struct{}{}, errs.NewMsg(errs.CodeParamInvalid, "bad %s", "param")
		},
	}
	d := testDeps{prefix: "x:"}
	return []Op{list.Bind(d), set.Bind(d), fail.Bind(d)}
}

func testApp(level Level) *fiber.App {
	app := fiber.New(fiber.Config{ErrorHandler: ErrHandler})
	Fiber(app.Group("/api"), FiberOptions{Principal: func(*fiber.Ctx) (Principal, error) {
		return Principal{User: "u", Level: level}, nil
	}}, testOps()...)
	return app
}

func httpDo(t *testing.T, app *fiber.App, method, url, body string) (int, []byte) {
	t.Helper()
	req := httptest.NewRequest(method, url, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw
}

func testRegistry() *mcp.Registry {
	reg := mcp.NewRegistry("test", "UTC")
	MCP(reg, testOps()...)
	return reg
}

func TestFiberSuccessAndPrincipal(t *testing.T) {
	status, raw := httpDo(t, testApp(Trade), "GET", "/api/things?symbol=BTC/USDT&tf=1h", "")
	if status != 200 {
		t.Fatalf("status %d: %s", status, raw)
	}
	var out listOut
	_ = json.Unmarshal(raw, &out)
	if len(out.Items) != 1 || out.Items[0] != "x:BTC/USDT" || out.Who != "u" {
		t.Fatalf("unexpected output %+v", out)
	}
}

func TestValidationErrorsMatchAcrossHTTPAndMCP(t *testing.T) {
	status, raw := httpDo(t, testApp(Trade), "GET", "/api/things?symbol=%20bad&tf=7x", "")
	if status != 400 {
		t.Fatalf("status %d: %s", status, raw)
	}
	var body ErrorBody
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	res := testRegistry().Call(context.Background(), mcp.Trade, "list_things", json.RawMessage(`{"symbol":" bad","timeframe":"7x"}`))
	if res.Error == nil {
		t.Fatal("expected MCP validation error")
	}
	if res.Error.Code != body.Error.Code || res.Error.Field != body.Error.Field || res.Error.Reason != body.Error.Message {
		t.Fatalf("HTTP %+v differs from MCP %+v", body.Error, res.Error)
	}
	if body.Error.Code != mcp.CodeInvalidArgument || body.Error.Field != "symbol" || !strings.Contains(body.Error.Message, "timeframe: failed tf") {
		t.Fatalf("unexpected error %+v", body.Error)
	}
}

func TestMalformedBodyMatches(t *testing.T) {
	status, raw := httpDo(t, testApp(Trade), "POST", "/api/thing", `{"name":"a","extra":1}`)
	var body ErrorBody
	_ = json.Unmarshal(raw, &body)
	res := testRegistry().Call(context.Background(), mcp.Trade, "set_thing", json.RawMessage(`{"name":"a","extra":1}`))
	if status != 400 || res.Error == nil || res.Error.Reason != body.Error.Message || body.Error.Field != "arguments" {
		t.Fatalf("status %d http %+v mcp %+v", status, body, res.Error)
	}
}

func TestLevelEnforcement(t *testing.T) {
	status, raw := httpDo(t, testApp(Read), "POST", "/api/thing", `{"name":"a"}`)
	if status != 403 || !strings.Contains(string(raw), `"code":"forbidden"`) {
		t.Fatalf("status %d: %s", status, raw)
	}
	if status, _ := httpDo(t, testApp(Operate), "POST", "/api/thing", `{"name":"a"}`); status != 200 {
		t.Fatalf("operate level rejected: %d", status)
	}
	res := testRegistry().Call(context.Background(), mcp.Read, "set_thing", json.RawMessage(`{"name":"a"}`))
	if res.Error == nil || res.Error.Code != mcp.CodeForbidden {
		t.Fatalf("MCP read level must not call an operate tool: %+v", res.Error)
	}
	if !(Principal{Account: "a", Level: mcp.Operate}).Can("a", mcp.Operate) ||
		(Principal{Account: "a", Level: mcp.Operate}).Can("b", mcp.Read) ||
		(Principal{Account: "a", Level: mcp.Read}).Can("a", mcp.Operate) {
		t.Fatal("Principal.Can account/level rules broken")
	}
}

func TestPagingMax(t *testing.T) {
	status, raw := httpDo(t, testApp(Trade), "GET", "/api/things?symbol=A&tf=1m&limit=51", "")
	var body ErrorBody
	_ = json.Unmarshal(raw, &body)
	res := testRegistry().Call(context.Background(), mcp.Trade, "list_things", json.RawMessage(`{"symbol":"A","timeframe":"1m","limit":51}`))
	if status != 400 || body.Error.Field != "limit" || res.Error == nil || res.Error.Field != "limit" || res.Error.Reason != body.Error.Message {
		t.Fatalf("status %d http %+v mcp %+v", status, body, res.Error)
	}
	if status, _ := httpDo(t, testApp(Trade), "GET", "/api/things?symbol=A&tf=1m&limit=50", ""); status != 200 {
		t.Fatalf("limit at max rejected: %d", status)
	}
	var schema map[string]any
	for _, tool := range testRegistry().List(mcp.Trade) {
		if tool.Name == "list_things" {
			raw, _ := json.Marshal(tool.InputSchema)
			_ = json.Unmarshal(raw, &schema)
		}
	}
	limit := schema["properties"].(map[string]any)["limit"].(map[string]any)
	if limit["maximum"].(float64) != 50 {
		t.Fatalf("schema must advertise the paging max: %v", limit)
	}
	if req := schema["required"].([]any); len(req) != 2 {
		t.Fatalf("required must follow validate tags: %v", req)
	}
}

func TestErrorJSONShapeAndMapping(t *testing.T) {
	status, raw := httpDo(t, testApp(Trade), "GET", "/api/fail", "")
	if status != 400 {
		t.Fatalf("errs.CodeParamInvalid must map to 400, got %d", status)
	}
	var generic map[string]map[string]any
	if err := json.Unmarshal(raw, &generic); err != nil {
		t.Fatal(err)
	}
	if generic["error"]["code"] != "invalid_argument" || generic["error"]["message"] != "bad param" || len(generic["error"]) != 2 {
		t.Fatalf("unexpected body %s", raw)
	}
	app := fiber.New(fiber.Config{ErrorHandler: ErrHandler})
	app.Get("/boom", func(*fiber.Ctx) error { return errors.New("boom") })
	app.Get("/nf", func(*fiber.Ctx) error { return fiber.ErrNotFound })
	if status, raw := httpDo(t, app, "GET", "/boom", ""); status != 500 || !strings.Contains(string(raw), `"code":"internal"`) {
		t.Fatalf("%d %s", status, raw)
	}
	if status, raw := httpDo(t, app, "GET", "/nf", ""); status != 404 || !strings.Contains(string(raw), `"code":"not_found"`) {
		t.Fatalf("%d %s", status, raw)
	}
	// MCP keeps hiding the detail of internal failures.
	if got := mcp.Classify(errors.New("secret")); got.Reason != "secret" {
		t.Fatalf("HTTP classification keeps detail: %+v", got)
	}
}

func TestOpenAPIContainsEveryRESTOperation(t *testing.T) {
	ops := testOps()
	doc := OpenAPI(DocInfo{Title: "t", Version: "1", Schemes: map[string]map[string]string{"basicAuth": BasicAuth()}}, Mount{Prefix: "/api", Ops: ops})
	if doc["openapi"] != "3.1.0" {
		t.Fatalf("openapi %v", doc["openapi"])
	}
	paths := doc["paths"].(map[string]any)
	for _, o := range ops {
		meta := o.Meta()
		item, ok := paths["/api"+meta.Path].(map[string]any)
		if !ok {
			t.Fatalf("%s missing from OpenAPI", meta.Name)
		}
		entry := item[strings.ToLower(meta.Method)].(map[string]any)
		if entry["operationId"] != meta.Name {
			t.Fatalf("operationId of %s is %v", meta.Name, entry["operationId"])
		}
	}
	get := paths["/api/things"].(map[string]any)["get"].(map[string]any)
	names := map[string]bool{}
	for _, p := range get["parameters"].([]any) {
		names[p.(map[string]any)["name"].(string)] = true
	}
	if !names["tf"] || !names["symbol"] || names["timeframe"] {
		t.Fatalf("GET parameters must use query names: %v", names)
	}
	post := paths["/api/thing"].(map[string]any)["post"].(map[string]any)
	if post["x-level"] != "operate" || post["x-idempotent"] != true || post["requestBody"] == nil {
		t.Fatalf("unexpected POST entry %v", post)
	}
	if exp := get["x-exposure"].([]string); len(exp) != 2 || exp[0] != "local" || exp[1] != "gateway" {
		t.Fatalf("exposure %v", exp)
	}
	if _, err := json.Marshal(doc); err != nil {
		t.Fatal(err)
	}
}

func TestExposureFiltering(t *testing.T) {
	reg := testRegistry()
	if got := reg.Exposed(ExposeGateway); len(got) != 1 || got[0] != "list_things" {
		t.Fatalf("gateway exposure %v", got)
	}
	if got := Names(ExposeRemote, testOps()...); len(got) != 2 {
		t.Fatalf("remote exposure %v", got)
	}
}

func TestTypeScriptContainsOperations(t *testing.T) {
	out := TypeScript(Section{Name: "test", Mounts: []Mount{{Prefix: "/api", Ops: testOps()}}})
	for _, want := range []string{"export interface TestListThingsInput {", "tf: string;", "'limit'?", "export type TestListThingsOutput", "list_things: { method: 'GET', path: '/api/things', level: 'read' }"} {
		if want == "'limit'?" {
			want = "limit?: number;"
		}
		if !strings.Contains(out, want) {
			t.Fatalf("TypeScript output misses %q:\n%s", want, out)
		}
	}
	if out != TypeScript(Section{Name: "test", Mounts: []Mount{{Prefix: "/api", Ops: testOps()}}}) {
		t.Fatal("TypeScript output must be deterministic")
	}
}

var _ = http.MethodGet

// A route refuses a compressed body and one above its limit by itself, whatever the server mounts ahead of it.
func TestFiberBodyLimits(t *testing.T) {
	limited := Operation[testDeps, setIn, struct{}]{
		Meta:   Meta{Name: "limited", Summary: "Limited", Method: http.MethodPost, Path: "/limited", MaxBody: 64},
		Handle: func(context.Context, testDeps, setIn) (struct{}, error) { return struct{}{}, nil },
	}
	app := fiber.New(fiber.Config{ErrorHandler: ErrHandler})
	Fiber(app, FiberOptions{}, limited.Bind(testDeps{}))
	for _, tc := range []struct {
		body, encoding string
		status         int
	}{{"", "", 0}, {strings.Repeat(" ", 64), "", 0}, {strings.Repeat(" ", 65), "", 413}, {"x", "gzip", 415}, {"", "identity", 0}} {
		req := httptest.NewRequest(http.MethodPost, "/limited", strings.NewReader(tc.body))
		if tc.encoding != "" {
			req.Header.Set("Content-Encoding", tc.encoding)
		}
		resp, err := app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		if refused := resp.StatusCode == 413 || resp.StatusCode == 415; refused != (tc.status != 0) || refused && resp.StatusCode != tc.status {
			t.Errorf("%d bytes, %q: %d, want %d", len(tc.body), tc.encoding, resp.StatusCode, tc.status)
		}
	}
}
