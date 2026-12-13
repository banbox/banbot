package editor

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/editor"

	"github.com/banbox/banbot/config"
	"github.com/gofiber/fiber/v2"
)

func editorTestApp(t *testing.T, raw []byte) (*fiber.App, *Handlers, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	server := newTestDevServer(dir)
	t.Cleanup(func() { server.Stop(); server.Join() })
	app := fiber.New()
	op.Fiber(app, op.FiberOptions{Principal: testPrincipal}, server.EditorOps()...)
	return app, server, path
}

func editorRequest(app *fiber.App, method, path string, body any) (int, map[string]any, error) {
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	response, err := app.Test(req, -1)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	var result map[string]any
	err = json.NewDecoder(response.Body).Decode(&result)
	return response.StatusCode, result, err
}

func TestWebEditorVersionsAndAtomicSave(t *testing.T) {
	raw := []byte("# 中文\r\nname: original\r\n")
	app, _, path := editorTestApp(t, raw)
	status, read, err := editorRequest(app, http.MethodGet, "/text?path="+url.QueryEscape("$/config.yml"), nil)
	if err != nil || status != http.StatusOK || read["data"] != string(raw) || read["digest"] != editor.Digest(raw) {
		t.Fatalf("read status=%d result=%v error=%v", status, read, err)
	}
	request := map[string]any{"path": "$/config.yml", "content": "name: edited\n"}
	status, _, err = editorRequest(app, http.MethodPost, "/save_text", request)
	if err != nil || status != http.StatusPreconditionRequired {
		t.Fatalf("unversioned save status=%d error=%v", status, err)
	}
	request["digest"] = read["digest"]
	status, saved, err := editorRequest(app, http.MethodPost, "/save_text", request)
	if err != nil || status != http.StatusOK || saved["digest"] != editor.Digest([]byte(request["content"].(string))) {
		t.Fatalf("save status=%d result=%v error=%v", status, saved, err)
	}
	request["content"] = "name: stale\n"
	status, _, err = editorRequest(app, http.MethodPost, "/save_text", request)
	if err != nil || status != http.StatusConflict {
		t.Fatalf("stale save status=%d error=%v", status, err)
	}
	actual, err := os.ReadFile(path)
	if err != nil || string(actual) != "name: edited\n" {
		t.Fatalf("stale editor overwrote current file: %q error=%v", actual, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0200 == 0 {
		t.Fatalf("atomic save lost owner write permission: %v", info.Mode())
	}
}

func TestWebEditorConcurrentVersionedSavesKeepOneWinner(t *testing.T) {
	raw := []byte("name: original\n")
	app, _, path := editorTestApp(t, raw)
	type outcome struct {
		status int
		err    error
	}
	outcomes := make(chan outcome, 2)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, name := range []string{"first", "second"} {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			<-start
			status, _, err := editorRequest(app, http.MethodPost, "/save_text", map[string]any{
				"path": "$/config.yml", "content": "name: " + name + "\n", "digest": editor.Digest(raw),
			})
			outcomes <- outcome{status, err}
		}(name)
	}
	close(start)
	wg.Wait()
	close(outcomes)
	counts := map[int]int{}
	for outcome := range outcomes {
		if outcome.err != nil {
			t.Fatal(outcome.err)
		}
		counts[outcome.status]++
	}
	if counts[http.StatusOK] != 1 || counts[http.StatusConflict] != 1 {
		t.Fatalf("concurrent versions = %v, want one accepted and one conflict", counts)
	}
	actual, err := os.ReadFile(path)
	if err != nil || (string(actual) != "name: first\n" && string(actual) != "name: second\n") {
		t.Fatalf("partial save = %q error=%v", actual, err)
	}
}

func TestWebEditorCreatesOptionalLocalConfigOnlyFromMissingVersion(t *testing.T) {
	app, _, basePath := editorTestApp(t, []byte("name: base\n"))
	path := filepath.Join(filepath.Dir(basePath), "config.local.yml")
	status, read, err := editorRequest(app, http.MethodGet, "/text?path="+url.QueryEscape(editor.LocalConfig), nil)
	if err != nil || status != http.StatusOK || read["data"] != "" || read["digest"] != editor.MissingDigest {
		t.Fatalf("optional file read status=%d result=%v error=%v", status, read, err)
	}
	save := map[string]any{"path": editor.LocalConfig, "content": "name: local\n", "digest": read["digest"]}
	status, _, err = editorRequest(app, http.MethodPost, "/save_text", save)
	if err != nil || status != http.StatusOK {
		t.Fatalf("create status=%d error=%v", status, err)
	}
	save["content"] = "name: stale\n"
	status, _, err = editorRequest(app, http.MethodPost, "/save_text", save)
	if err != nil || status != http.StatusConflict {
		t.Fatalf("stale create status=%d error=%v", status, err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "name: local\n" {
		t.Fatalf("local config=%q error=%v", got, err)
	}
}

func TestWebEditorDigestSurvivesReadOnlyConfigLoad(t *testing.T) {
	raw := []byte(separateTestConfig)
	app, server, path := editorTestApp(t, raw)
	_, read, err := editorRequest(app, http.MethodGet, "/text?path="+url.QueryEscape("$/config.yml"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := config.LoadSpec(&config.LoadOptions{Configs: []string{path}, NoDefault: true, DataDir: server.DataDir()}, false); err != nil {
		t.Fatal(err)
	}
	loaded, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(loaded, raw) {
		t.Fatalf("loading changed the editor source: %v", err)
	}
	status, _, err := editorRequest(app, http.MethodPost, "/save_text", map[string]any{
		"path": "$/config.yml", "content": separateTestConfig + "# edited\n", "digest": read["digest"],
	})
	if err != nil || status != http.StatusOK {
		t.Fatalf("read-only load invalidated editor digest: status=%d error=%v", status, err)
	}
	actual, err := os.ReadFile(path)
	if err != nil || string(actual) != separateTestConfig+"# edited\n" {
		t.Fatalf("editor save failed: %v", err)
	}
}

const webFactorConfig = `run_policy:
  - name: MomentumVol
    id: cross-section
    capital_weight: 0.5
    engine: factor
    archive: fixtures/history.jsonl
execution:
  mode: events
data:
  namespace: research-input
`
