package deploy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"archive/zip"

	"github.com/banbox/banbot/web/workspace/pkg"
	"github.com/gofiber/fiber/v2"
	"golang.org/x/crypto/bcrypt"
	"gopkg.in/yaml.v3"
)

const packageTestConfig = `
config_version: 2
name: demo-bot
env: dry_run
time_start: "2024-01-01T00:00:00Z"
time_end: "2024-06-01T00:00:00Z"
bt_slippage_bps: 3
markets:
  crypto: {venue: demo, type: linear}
venues:
  demo:
    proxy: http://127.0.0.1:7890
    fees: {maker: 0.0002}
database:
  url: postgresql://qdbuser:db-password-1@localhost:8812/qdb
  auto_create: true
spider_addr: 127.0.0.1:19223
base_currency: USDT
wallet_amounts: {USDT: 1000}
pairs: ["BTC/USDT:USDT"]
llm_models:
  gpt:
    api_key: llm-key-1
rpc_channels:
  tg:
    type: telegram
    token: tg-token-1
execution:
  hub_socket: /Users/dev/data/execution/hub.sock
  funding_policy: explicit-zero
accounts:
  live:
    funding_policy: required-stream
    api_server:
      pwd: dev-dash-password
    venue: demo
    prod: {api_key: live-api-key-1, api_secret: 'live-api-secret-$1'}
    test: {api_key: test-api-key-1, api_secret: test-api-secret-1}
  watch:
    no_trade: true
run_policy:
  - name: deploy-test
    run_timeframes: [1m]
    params: {period: 7}
`

func newPackageTestServer(t *testing.T) (*Handlers, *fiber.App, string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.yml"), []byte(packageTestConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	s := newTestDevServer(dir)
	// A build goroutine keeps removing its work directory and writing the task
	// center after its status turns terminal; let it return before t.TempDir
	// is deleted (cleanups run last-in first-out).
	t.Cleanup(s.packages.Wait)
	app := fiber.New()
	s.RegPackageAPI(app.Group("/api/dev"))
	return s, app, dir
}

func packagePost(t *testing.T, app *fiber.App, body string) (int, []byte) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/dev/deploy_package", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rsp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer rsp.Body.Close()
	raw, _ := io.ReadAll(rsp.Body)
	return rsp.StatusCode, raw
}

func packageGet(t *testing.T, app *fiber.App, url string) (int, http.Header, []byte) {
	t.Helper()
	rsp, err := app.Test(httptest.NewRequest(http.MethodGet, url, nil), -1)
	if err != nil {
		t.Fatal(err)
	}
	defer rsp.Body.Close()
	raw, _ := io.ReadAll(rsp.Body)
	return rsp.StatusCode, rsp.Header, raw
}

func waitPackage(t *testing.T, app *fiber.App, id, state string) pkg.Status {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		code, _, raw := packageGet(t, app, "/api/dev/deploy_package_status?id="+id)
		var rsp pkg.Status
		if code == 200 && json.Unmarshal(raw, &rsp) == nil && rsp.State == state {
			return rsp
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("task %s never reached %s", id, state)
	return pkg.Status{}
}

func fakeBuild(_ context.Context, goos, goarch, out string) (string, error) {
	return "", os.WriteFile(out, []byte("binary-"+goos+"-"+goarch), 0o755)
}

func TestDeployPackageEndToEnd(t *testing.T) {
	s, app, dir := newPackageTestServer(t)
	s.packages.Build = fakeBuild
	code, raw := packagePost(t, app, `{"os":"windows","arch":"arm64","server_host":"bot.example.com","port":8123,"username":"alice","include_secrets":false,"turnstile":{"site_key":"0xSITE","secret_key":"0xSECRET"}}`)
	if code != 200 {
		t.Fatalf("%d %s", code, raw)
	}
	var created pkg.CreateOut
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatal(err)
	}
	access := created.Access
	if access.Username != "alice" || !strings.HasPrefix(access.Key, "bbk_") || access.AddressHint != "http://bot.example.com:8123" ||
		!strings.HasPrefix(access.ConnectionCode, "banbot-connect:v1:") {
		t.Fatalf("bad access %+v", access)
	}
	status := waitPackage(t, app, created.TaskID, "ready")
	if status.Progress != 1 || status.Size == 0 || !strings.HasPrefix(status.FileName, "banbot-live-windows-arm64-") ||
		!strings.HasSuffix(status.FileName, ".zip") || status.DownloadURL != "/api/dev/deploy_package_file?id="+created.TaskID {
		t.Fatalf("bad status %+v", status)
	}
	// The plaintext key is only in the creation response.
	_, _, statusRaw := packageGet(t, app, "/api/dev/deploy_package_status?id="+created.TaskID)
	if bytes.Contains(statusRaw, []byte(access.Key)) {
		t.Fatal("status leaks the key")
	}
	code, header, zipRaw := packageGet(t, app, status.DownloadURL)
	if code != 200 || !strings.Contains(header.Get("Content-Disposition"), "attachment") ||
		!strings.Contains(header.Get("Content-Disposition"), status.FileName) || header.Get("Content-Type") != "application/zip" {
		t.Fatalf("download failed: %d %v", code, header)
	}
	zipPath := filepath.Join(t.TempDir(), "dl.zip")
	if err := os.WriteFile(zipPath, zipRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	files := readTestZip(t, zipPath)
	if got := zipText(t, files["banbot-live/banbot.exe"]); got != "binary-windows-arm64" {
		t.Fatalf("unexpected binary %q", got)
	}
	var cfg struct {
		APIServer struct {
			Users []struct {
				User    string `yaml:"user"`
				PwdHash string `yaml:"pwd_hash"`
			} `yaml:"users"`
		} `yaml:"api_server"`
	}
	if err := yaml.Unmarshal([]byte(zipText(t, files["banbot-live/config.yml"])), &cfg); err != nil {
		t.Fatal(err)
	}
	if len(cfg.APIServer.Users) != 1 || cfg.APIServer.Users[0].User != "alice" ||
		bcrypt.CompareHashAndPassword([]byte(cfg.APIServer.Users[0].PwdHash), []byte(access.Key)) != nil {
		t.Fatal("package hash must verify the exported key")
	}
	for name, f := range files {
		if strings.HasSuffix(name, "/") || name == "banbot-live/banbot.exe" {
			continue
		}
		text := zipText(t, f)
		if strings.Contains(text, access.Key) || strings.Contains(text, strings.TrimPrefix(access.Key, "bbk_")) {
			t.Fatalf("%s contains the plaintext key", name)
		}
		for _, secret := range []string{"live-api-key-1", "db-password-1", "tg-token-1"} {
			if strings.Contains(text, secret) {
				t.Fatalf("%s contains %q without include_secrets", name, secret)
			}
		}
	}
	if !strings.Contains(zipText(t, files["banbot-live/config.local.yml"]), "0xSECRET") {
		t.Fatal("turnstile secret belongs in config.local.yml")
	}
	// Only the final zip remains in the package directory.
	entries, _ := os.ReadDir(filepath.Join(dir, pkg.DirName))
	if len(entries) != 1 || entries[0].Name() != created.TaskID+".zip" {
		t.Fatalf("leftover files: %v", entries)
	}
	if info, _ := os.Stat(filepath.Join(dir, pkg.DirName)); info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("package directory must be private, mode %o", info.Mode().Perm())
	}
}

func TestDeployPackageValidationAndMethods(t *testing.T) {
	s, app, _ := newPackageTestServer(t)
	s.packages.Build = fakeBuild
	for _, body := range []string{`{"os":"mac","arch":"amd64"}`, `{"os":"linux","arch":"amd64","port":99999}`,
		`{"os":"linux","arch":"amd64","extra":1}`, `not json`, `{"os":"linux","arch":"amd64"} {}`,
		`{"os":"linux","arch":"amd64","server_host":"https://x.com"}`} {
		if code, _ := packagePost(t, app, body); code != 400 {
			t.Fatalf("%s -> %d", body, code)
		}
	}
	req := httptest.NewRequest(http.MethodPost, "/api/dev/deploy_package", strings.NewReader(`{"os":"linux","arch":"amd64"}`))
	req.Header.Set("Content-Type", "text/plain")
	if rsp, _ := app.Test(req, -1); rsp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("content type not enforced: %d", rsp.StatusCode)
	}
	req = httptest.NewRequest(http.MethodPost, "/api/dev/deploy_package", strings.NewReader(`{"os":"linux","arch":"amd64"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "http://evil.example")
	if rsp, _ := app.Test(req, -1); rsp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin request must be refused: %d", rsp.StatusCode)
	}
}

func TestDeployPackageSingleBuildAndCancel(t *testing.T) {
	s, app, _ := newPackageTestServer(t)
	started, release := make(chan struct{}), make(chan struct{})
	s.packages.Build = func(ctx context.Context, goos, goarch, out string) (string, error) {
		close(started)
		select {
		case <-ctx.Done():
			return "compiler output", ctx.Err()
		case <-release:
			return "", os.WriteFile(out, []byte("x"), 0o755)
		}
	}
	code, raw := packagePost(t, app, `{"os":"linux","arch":"amd64"}`)
	if code != 200 {
		t.Fatalf("%d %s", code, raw)
	}
	var created pkg.CreateOut
	_ = json.Unmarshal(raw, &created)
	<-started
	if code, raw := packagePost(t, app, `{"os":"linux","arch":"amd64"}`); code != http.StatusConflict {
		t.Fatalf("second build must be refused with 409, got %d %s", code, raw)
	}
	if st := waitPackage(t, app, created.TaskID, "building"); st.Progress <= 0 || st.Progress >= 1 {
		t.Fatalf("progress %v", st.Progress)
	}
	// Not downloadable while building.
	if code, _, _ := packageGet(t, app, "/api/dev/deploy_package_file?id="+created.TaskID); code != 404 {
		t.Fatalf("building task download: %d", code)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/dev/deploy_package_cancel", strings.NewReader(`{"id":"`+created.TaskID+`"}`))
	req.Header.Set("Content-Type", "application/json")
	if rsp, err := app.Test(req, -1); err != nil || rsp.StatusCode != 200 {
		t.Fatalf("cancel failed: %v %v", err, rsp)
	}
	st := waitPackage(t, app, created.TaskID, "failed")
	if st.Error != "cancelled" {
		t.Fatalf("unexpected error %q", st.Error)
	}
	// The slot is free again afterwards.
	s.packages.Build = fakeBuild
	deadline := time.Now().Add(5 * time.Second)
	for {
		code, raw := packagePost(t, app, `{"os":"linux","arch":"amd64"}`)
		if code == 200 {
			var again pkg.CreateOut
			_ = json.Unmarshal(raw, &again)
			waitPackage(t, app, again.TaskID, "ready")
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("build slot never released, last status %d", code)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestDeployPackageBuildFailureIsSanitized(t *testing.T) {
	s, app, _ := newPackageTestServer(t)
	s.packages.Build = func(context.Context, string, string, string) (string, error) {
		return "main.go:3: undefined: foo\napi_key=SUPERSECRETVALUE\n", errors.New("exit status 1")
	}
	_, raw := packagePost(t, app, `{"os":"linux","arch":"amd64"}`)
	var created pkg.CreateOut
	_ = json.Unmarshal(raw, &created)
	st := waitPackage(t, app, created.TaskID, "failed")
	if !strings.Contains(st.Error, "undefined: foo") || strings.Contains(st.Error, "SUPERSECRETVALUE") {
		t.Fatalf("unexpected error %q", st.Error)
	}
	if code, _, _ := packageGet(t, app, "/api/dev/deploy_package_file?id="+created.TaskID); code != 404 {
		t.Fatalf("failed task download: %d", code)
	}
}

func TestDeployPackageCaptchaRejectedOverHTTP(t *testing.T) {
	s, app, _ := newPackageTestServer(t)
	s.packages.Build = fakeBuild
	if code, raw := packagePost(t, app, `{"os":"linux","arch":"amd64","captcha":"bogus"}`); code != 400 {
		t.Fatalf("bogus captcha: %d %s", code, raw)
	}
	if code, raw := packagePost(t, app, `{"os":"linux","arch":"amd64","captcha":"pow","turnstile":{"site_key":"0xSITE"}}`); code != 400 {
		t.Fatalf("pow+turnstile: %d %s", code, raw)
	}
}

func readTestZip(t *testing.T, path string) map[string]*zip.File {
	t.Helper()
	reader, err := zip.OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reader.Close() })
	files := map[string]*zip.File{}
	for _, f := range reader.File {
		files[f.Name] = f
	}
	return files
}

func zipText(t *testing.T, f *zip.File) string {
	t.Helper()
	rc, err := f.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// A reloaded page continues the build with its credentials until they are released.
func TestDeployPackageResume(t *testing.T) {
	s, app, _ := newPackageTestServer(t)
	s.packages.Build = fakeBuild
	call := func(path, body string, out any) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/dev/"+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rsp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		defer rsp.Body.Close()
		raw, _ := io.ReadAll(rsp.Body)
		if rsp.StatusCode != 200 {
			t.Fatalf("%s: %d %s", path, rsp.StatusCode, raw)
		}
		if err = json.Unmarshal(raw, out); err != nil {
			t.Fatal(err)
		}
	}
	resume := func() (out pkg.ResumeOut) {
		call("deploy_package_resume", `{}`, &out)
		return
	}
	var created pkg.CreateOut
	call("deploy_package", `{"os":"linux","arch":"amd64"}`, &created)
	waitPackage(t, app, created.TaskID, "ready")
	if got := resume(); got.TaskID != created.TaskID || got.Access == nil || *got.Access != created.Access {
		t.Fatalf("resume = %+v", got)
	}
	var released pkg.ReleaseOut
	call("deploy_package_release", `{"id":"`+created.TaskID+`","dismiss":false}`, &released)
	if got := resume(); got.TaskID != created.TaskID || got.Access != nil {
		t.Fatalf("released key came back: %+v", got)
	}
	call("deploy_package_release", `{"id":"`+created.TaskID+`","dismiss":true}`, &released)
	if got := resume(); got.TaskID != "" || got.Access != nil {
		t.Fatalf("dismissed task resumed: %+v", got)
	}
}
