package dev

import (
	"context"
	"fmt"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/op"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/gofiber/fiber/v2"
)

const workbenchTestConfig = `# retained comment
extra_root: {keep: true}
run_policy:
  - name: unrelated
    extra_policy: preserved
  - name: trial
    engine: factor
    factor:
      archive: fixture.gob
      portfolio:
        k: 10
        extra_portfolio: keep
      expressions:
        schema_version: 1
        timeframe: 1h
        outputs: {score: "1"}
        extra_expression: retained
`

func TestFactorWorkbenchDraftRoundTrip(t *testing.T) {
	index, k := 1, "4"
	draft, err := editWorkbenchDraft(workbenchDraftRequest{
		Config: workbenchTestConfig, Index: &index, Changes: map[string]*string{"portfolio.k": &k},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(draft.Policies) != 1 || draft.Policies[0].Index != 1 || draft.Policies[0].Fields["portfolio.k"] != "4" {
		t.Fatalf("unexpected form data: %+v", draft.Policies)
	}
	for _, want := range []string{"# retained comment", "extra_root: {keep: true}", "extra_portfolio: keep",
		"archive: fixture.gob", "extra_policy: preserved", "extra_expression: retained"} {
		if !strings.Contains(draft.Config, want) {
			t.Errorf("round trip lost %q", want)
		}
	}
	newSpec := strings.ReplaceAll(draft.Policies[0].Fields["expressions"], "1h", "2h")
	draft, err = editWorkbenchDraft(workbenchDraftRequest{Config: draft.Config, Index: &index,
		Changes: map[string]*string{"expressions": &newSpec, "portfolio.k": nil}})
	if err != nil || !strings.Contains(draft.Config, "timeframe: 2h") ||
		!strings.Contains(draft.Config, "extra_expression: retained") || strings.Contains(draft.Config, "k: 4") {
		t.Fatalf("expression edit or clear failed: %+v %v", draft, err)
	}
}

func TestFactorWorkbenchCompilerDiagnostics(t *testing.T) {
	app := fiber.New()
	op.Fiber(app, op.FiberOptions{}, (&DevServer{}).factorAuthOps()[0])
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
		resp, err := app.Test(req)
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

func TestFactorResearchArchiveAndCommandBoundary(t *testing.T) {
	dataDir := t.TempDir()
	archives := filepath.Join(dataDir, "factor-archives")
	if err := os.Mkdir(archives, 0700); err != nil {
		t.Fatal(err)
	}
	sample := "archive with spaces; touch injected.gob"
	if err := os.WriteFile(filepath.Join(archives, sample), []byte("archive"), 0600); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(dataDir, "outside.gob")
	if err := os.WriteFile(outside, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(archives, "escape.gob")); err != nil {
		t.Fatal(err)
	}
	makeConfig := func(name string) string {
		return fmt.Sprintf("database: {url: hidden}\nrun_policy:\n  - {name: momentum-vol, engine: factor, archive: %q}\n", name)
	}
	for _, name := range []string{outside, "../outside.gob", "sub/../" + sample, "escape.gob", "${HOME}/private"} {
		if err := prepareFactorResearch(dataDir, t.TempDir(), makeConfig(name)); err == nil {
			t.Fatalf("accepted unsafe path %q", name)
		}
	}
	for _, scope := range []string{"execution: {store: private}\n", "accounts: {live: {}}\n"} {
		if err := prepareFactorResearch(dataDir, t.TempDir(), scope+makeConfig(sample)); err == nil {
			t.Fatalf("accepted external account settings %q", scope)
		}
	}
	dir := t.TempDir()
	if err := prepareFactorResearch(dataDir, dir, "execution: {funding_policy: explicit-zero}\n"+makeConfig(sample)); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(dir, "config.yml"))
	if err != nil || !strings.Contains(string(body), "archive-0.gob") || !strings.Contains(string(body), "funding_policy: explicit-zero") ||
		strings.Contains(string(body), "touch injected") || strings.Contains(string(body), "hidden") {
		t.Fatalf("unexpected private config: %s, %v", body, err)
	}
	cmd := newFactorResearchCommand(context.Background(), "/bin/banbot", dir)
	expected := []string{"/bin/banbot", "research", "--no-default", "--net-off", "--level", "error",
		"--datadir", dir, "--config", filepath.Join(dir, "config.yml")}
	if !reflect.DeepEqual(cmd.Args, expected) || cmd.Dir != dir || len(cmd.Env) != 3 {
		t.Fatalf("unexpected invocation: %q, dir %q, env %q", cmd.Args, cmd.Dir, cmd.Env)
	}
}

func TestFactorResearchAccessAndArtifactPaging(t *testing.T) {
	dir := t.TempDir()
	server := newDevServer(DevDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: &config.Snapshot{DataDir: dir}},
	}})
	defer server.Stop()
	app := fiber.New()
	app.Use(webBasicAuth("test-password"))
	server.regFactorResearchAPI(app)
	request := func(method, path, origin string, auth bool, status int) {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		if auth {
			req.SetBasicAuth("banbot", "test-password")
		}
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		resp, err := app.Test(req)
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
	server.factorResearch.enabled = true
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
	server.regFactorResearchAPI(openApp)
	for _, route := range []string{"/factor_research", "/factor_research/id?id=" + id} {
		resp, err := openApp.Test(httptest.NewRequest(http.MethodGet, route, nil))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != 403 {
			t.Fatalf("accepted an unprotected developer server: %d", resp.StatusCode)
		}
	}

	stream := "diagnostic\n" + strings.Repeat("{\"Kind\":\"evaluation\",\"Report\":{}}\n", 26) +
		"{\"Kind\":\"decision\"}\n{\"Column\":\"score\"}\n[{\"ManifestID\":\"sample\"}]\n"
	page, err := readFactorArtifact(strings.NewReader(stream), "evaluation", 0)
	if err != nil || len(page.Rows) != 25 || page.Next != 25 {
		t.Fatalf("incorrect first page: %+v %v", page, err)
	}
	page, err = readFactorArtifact(strings.NewReader(stream), "evaluation", page.Next)
	if err != nil || len(page.Rows) != 1 || page.Next != 0 {
		t.Fatalf("incorrect last page: %+v %v", page, err)
	}
	for _, kind := range []string{"summary", "portfolio", "panel"} {
		page, err = readFactorArtifact(strings.NewReader(stream), kind, 0)
		if err != nil || len(page.Rows) != 1 {
			t.Fatalf("missing %s: %+v %v", kind, page, err)
		}
	}
}
