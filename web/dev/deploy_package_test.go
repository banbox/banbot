package dev

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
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

	"github.com/banbox/banbot/config"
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

var packageTestSecrets = []string{"db-password-1", "llm-key-1", "tg-token-1", "live-api-key-1", "live-api-secret-$1",
	"test-api-key-1", "test-api-secret-1", "dev-dash-password", "7890"}

func testPackageParams(t *testing.T, req packageRequest) packageConfigParams {
	t.Helper()
	if err := normalizePackageRequest(&req); err != nil {
		t.Fatal(err)
	}
	hash, err := bcrypt.GenerateFromPassword([]byte("bbk_test"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	return packageConfigParams{Request: req, PasswordHash: string(hash), JWTSecret: strings.Repeat("j", 64),
		Now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
}

func TestPackageConfigWithoutSecrets(t *testing.T) {
	params := testPackageParams(t, packageRequest{OS: "linux", Arch: "amd64", ServerHost: "bot.example.com", Port: 8123})
	res, err := buildPackageConfig(packageTestConfig, params)
	if err != nil {
		t.Fatal(err)
	}
	if res.Local != nil {
		t.Fatalf("no local file expected:\n%s", res.Local)
	}
	text := string(res.Config)
	for _, secret := range packageTestSecrets {
		if strings.Contains(text, secret) {
			t.Fatalf("secret %q leaked into config.yml:\n%s", secret, text)
		}
	}
	for _, unwanted := range []string{"bt_slippage_bps", "time_end", "llm_models", "proxy", "api_server:\n    pwd"} {
		if strings.Contains(text, unwanted) {
			t.Fatalf("development-only key %q must be removed:\n%s", unwanted, text)
		}
	}
	for _, want := range []string{"BANBOT_ACCOUNTS_LIVE_PROD_API_KEY", "BANBOT_DATABASE_URL", "BANBOT_RPC_CHANNELS_TG_TOKEN",
		"$execution/hub.sock", "env: prod"} {
		if !strings.Contains(strings.ReplaceAll(text, `\u0024`, "\x24"), want) {
			t.Fatalf("missing %q in config.yml:\n%s", want, text)
		}
	}
	names := map[string]bool{}
	for _, v := range res.EnvVars {
		names[v.Name] = true
	}
	if !names["BANBOT_ACCOUNTS_LIVE_PROD_API_SECRET"] || !names["BANBOT_DATABASE_URL"] {
		t.Fatalf("env vars incomplete: %+v", res.EnvVars)
	}
	// The account without credentials is not tradable and gets no placeholder.
	if names["BANBOT_ACCOUNTS_WATCH_PROD_API_KEY"] || len(res.Accounts) != 1 || res.Accounts[0] != "live" {
		t.Fatalf("unexpected accounts %v / vars %+v", res.Accounts, res.EnvVars)
	}

	var doc map[string]any
	if err := yaml.Unmarshal(res.Config, &doc); err != nil {
		t.Fatal(err)
	}
	api := doc["api_server"].(map[string]any)
	if api["enable"] != true || api["bind_ip"] != "0.0.0.0" || api["port"] != 8123 || len(api["jwt_secret_key"].(string)) < 43 {
		t.Fatalf("unexpected api_server: %v", api)
	}
	origins := api["CORS_origins"].([]any)
	if len(origins) != 3 || origins[0] != "http://bot.example.com:8123" {
		t.Fatalf("unexpected CORS origins %v", origins)
	}
	user := api["users"].([]any)[0].(map[string]any)
	roles := user["acc_roles"].(map[string]any)
	if user["user"] != "bot" || len(roles) != 1 || roles["live"] != "trade" {
		t.Fatalf("unexpected user %v", user)
	}
	if bcrypt.CompareHashAndPassword([]byte(user["pwd_hash"].(string)), []byte("bbk_test")) != nil {
		t.Fatal("pwd_hash must survive YAML round trip")
	}
	if _, ok := api["turnstile"]; ok {
		t.Fatal("turnstile must be absent")
	}
	pow, _ := api["pow_captcha"].(map[string]any)
	if pow["enable"] != true {
		t.Fatalf("pow_captcha must default to enabled: %v", api["pow_captcha"])
	}
}

func TestPackageCaptchaModes(t *testing.T) {
	gen := func(req packageRequest) map[string]any {
		t.Helper()
		res, err := buildPackageConfig(packageTestConfig, testPackageParams(t, req))
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		if err := yaml.Unmarshal(res.Config, &doc); err != nil {
			t.Fatal(err)
		}
		return doc["api_server"].(map[string]any)
	}
	base := packageRequest{OS: "linux", Arch: "amd64"}
	// explicit pow and the default are the same
	for _, c := range []string{"", "pow", "POW"} {
		req := base
		req.Captcha = c
		api := gen(req)
		if p, _ := api["pow_captcha"].(map[string]any); p["enable"] != true || api["turnstile"] != nil {
			t.Fatalf("captcha=%q: %v", c, api)
		}
	}
	// turnstile parameters without captcha keep the legacy behaviour
	req := base
	req.Turnstile = &packageTurnstile{SiteKey: "0xSITE"}
	if api := gen(req); api["pow_captcha"] != nil || api["turnstile"] == nil {
		t.Fatalf("legacy turnstile: %v", api)
	}
	req.Captcha = "turnstile"
	if api := gen(req); api["pow_captcha"] != nil || api["turnstile"] == nil {
		t.Fatalf("explicit turnstile: %v", api)
	}
	req = base
	req.Captcha = "none"
	if api := gen(req); api["pow_captcha"] != nil || api["turnstile"] != nil {
		t.Fatalf("none: %v", api)
	}
	for i, bad := range []packageRequest{
		{OS: "linux", Arch: "amd64", Captcha: "recaptcha"},
		{OS: "linux", Arch: "amd64", Captcha: "pow", Turnstile: &packageTurnstile{SiteKey: "0xSITE"}},
		{OS: "linux", Arch: "amd64", Captcha: "turnstile"},
	} {
		if err := normalizePackageRequest(&bad); err == nil {
			t.Fatalf("case %d should be rejected", i)
		}
	}
	s, app, _ := newPackageTestServer(t)
	s.packages.build = fakeBuild
	if code, raw := packagePost(t, app, `{"os":"linux","arch":"amd64","captcha":"bogus"}`); code != 400 {
		t.Fatalf("bogus captcha: %d %s", code, raw)
	}
	if code, raw := packagePost(t, app, `{"os":"linux","arch":"amd64","captcha":"pow","turnstile":{"site_key":"0xSITE"}}`); code != 400 {
		t.Fatalf("pow+turnstile: %d %s", code, raw)
	}
}

func TestPackageConfigLoadsWithSecretsFile(t *testing.T) {
	dir := t.TempDir()
	params := testPackageParams(t, packageRequest{OS: "linux", Arch: "arm64", IncludeSecrets: true,
		Turnstile: &packageTurnstile{SiteKey: "0xSITE", SecretKey: "0xSECRET"}})
	res, err := buildPackageConfig(packageTestConfig, params)
	if err != nil {
		t.Fatal(err)
	}
	if res.Local == nil {
		t.Fatal("secrets requested: config.local.yml expected")
	}
	for _, secret := range []string{"db-password-1", "live-api-key-1", "live-api-secret-$1", "tg-token-1", "0xSECRET"} {
		if !strings.Contains(strings.ReplaceAll(string(res.Local), `\u0024`, "\x24"), secret) {
			t.Fatalf("%q missing from config.local.yml:\n%s", secret, res.Local)
		}
		if strings.Contains(string(res.Config), secret) {
			t.Fatalf("%q must not be in config.yml", secret)
		}
	}
	for _, secret := range []string{"test-api-key-1", "dev-dash-password", "llm-key-1"} {
		if strings.Contains(string(res.Local), secret) || strings.Contains(string(res.Config), secret) {
			t.Fatalf("%q must be dropped", secret)
		}
	}
	main, local := filepath.Join(dir, "config.yml"), filepath.Join(dir, "config.local.yml")
	if err := os.WriteFile(main, res.Config, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(local, res.Local, 0o600); err != nil {
		t.Fatal(err)
	}
	spec, loadErr := config.LoadRunSpec(&config.CmdArgs{NoDefault: true, DataDir: dir, Configs: []string{main, local}}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	root := spec.Config().Root
	prod := root.Accounts["live"].Prod
	if root.Env != "prod" || prod == nil || prod.APIKey != "live-api-key-1" || prod.APISecret != "live-api-secret-$1" ||
		root.Database.Url != "postgresql://qdbuser:db-password-1@localhost:8812/qdb" {
		t.Fatalf("merged config lost values: env=%s prod=%+v db=%+v", root.Env, prod, root.Database)
	}
	api := root.APIServer
	if api.Turnstile.SecretKey != "0xSECRET" || api.Turnstile.SiteKey != "0xSITE" || !api.Turnstile.Enable || api.Turnstile.SecretEnv != "" {
		t.Fatalf("unexpected turnstile %+v", api.Turnstile)
	}
	if bcrypt.CompareHashAndPassword([]byte(api.Users[0].PasswordHash), []byte("bbk_test")) != nil {
		t.Fatal("hash broken by environment expansion")
	}
}

func TestPackageConfigEnvPlaceholdersResolve(t *testing.T) {
	dir := t.TempDir()
	params := testPackageParams(t, packageRequest{OS: "windows", Arch: "amd64", Turnstile: &packageTurnstile{SiteKey: "0xSITE"}})
	res, err := buildPackageConfig(packageTestConfig, params)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("BANBOT_ACCOUNTS_LIVE_PROD_API_KEY", "env-key")
	t.Setenv("BANBOT_DATABASE_URL", "postgresql://u:p@h:1/db")
	t.Setenv(packageTurnstileEnv, "ts-secret")
	main := filepath.Join(dir, "config.yml")
	if err := os.WriteFile(main, res.Config, 0o600); err != nil {
		t.Fatal(err)
	}
	spec, loadErr := config.LoadRunSpec(&config.CmdArgs{NoDefault: true, DataDir: dir, Configs: []string{main}}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	root := spec.Config().Root
	if root.Accounts["live"].Prod.APIKey != "env-key" || root.Database.Url != "postgresql://u:p@h:1/db" {
		t.Fatalf("environment placeholders not expanded: %+v", root.Accounts["live"])
	}
	if ts := root.APIServer.Turnstile; ts.SecretEnv != packageTurnstileEnv || ts.SecretKey != "" || ts.SiteKey != "0xSITE" {
		t.Fatalf("unexpected turnstile %+v", ts)
	}
	found := false
	for _, v := range res.EnvVars {
		found = found || v.Name == packageTurnstileEnv
	}
	if !found {
		t.Fatal("turnstile env var must be listed")
	}
}

func TestPackageConfigRejectsUnusableWorkspace(t *testing.T) {
	params := testPackageParams(t, packageRequest{OS: "linux", Arch: "amd64"})
	for name, raw := range map[string]string{
		"no accounts":  "markets: {crypto: {venue: demo}}\n",
		"no broker":    "markets: {research: {data: demo}}\naccounts: {a: {}}\n",
		"no markets":   "accounts: {a: {}}\n",
		"all no_trade": "markets: {crypto: {venue: demo}}\naccounts: {a: {no_trade: true}}\n",
		"bad yaml":     "a: [",
	} {
		if _, err := buildPackageConfig(raw, params); err == nil {
			t.Fatalf("%s: expected error", name)
		}
	}
}

func TestPackageRequestValidation(t *testing.T) {
	ok := packageRequest{OS: "Linux", Arch: "ARM64", ServerHost: "2001:db8::1", Port: 0}
	if err := normalizePackageRequest(&ok); err != nil || ok.Port != 8000 || ok.Username != "bot" || ok.Role != "trade" ||
		ok.ServerHost != "[2001:db8::1]" || packageAddress(ok.ServerHost, 8000) != "http://[2001:db8::1]:8000" {
		t.Fatalf("defaults wrong: %v %+v", err, ok)
	}
	bad := []packageRequest{
		{OS: "darwin", Arch: "amd64"}, {OS: "linux", Arch: "386"}, {OS: "linux", Arch: "amd64", Port: 70000},
		{OS: "linux", Arch: "amd64", Port: -1}, {OS: "linux", Arch: "amd64", ServerHost: "http://x.com"},
		{OS: "linux", Arch: "amd64", ServerHost: "x.com:80"}, {OS: "linux", Arch: "amd64", ServerHost: "a b"},
		{OS: "linux", Arch: "amd64", ServerHost: "x.com/path"}, {OS: "linux", Arch: "amd64", ServerHost: "-x.com"},
		{OS: "linux", Arch: "amd64", Username: "a b"}, {OS: "linux", Arch: "amd64", Username: "../x"},
		{OS: "linux", Arch: "amd64", Username: strings.Repeat("a", 33)}, {OS: "linux", Arch: "amd64", Role: "root"},
		{OS: "linux", Arch: "amd64", Turnstile: &packageTurnstile{SecretKey: "only-secret"}},
		{OS: "linux", Arch: "amd64", Turnstile: &packageTurnstile{SiteKey: "a b"}},
	}
	for i, req := range bad {
		if err := normalizePackageRequest(&req); err == nil {
			t.Fatalf("case %d should be rejected: %+v", i, req)
		}
	}
	for _, host := range []string{"example.com", "10.0.0.1", "bot-1.example.co.uk"} {
		req := packageRequest{OS: "windows", Arch: "amd64", ServerHost: host}
		if err := normalizePackageRequest(&req); err != nil {
			t.Fatalf("%s: %v", host, err)
		}
	}
}

func TestPackageConnectionCodeAndKey(t *testing.T) {
	key, hash, err := newPackageKey()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(key, packageKeyPrefix))
	if !strings.HasPrefix(key, "bbk_") || err != nil || len(raw) != 32 {
		t.Fatalf("key must be bbk_ + 256 bits base64url: %q", key)
	}
	if cost, err := bcrypt.Cost([]byte(hash)); err != nil || cost < 12 {
		t.Fatalf("bcrypt cost %d err %v", cost, err)
	}
	if bcrypt.CompareHashAndPassword([]byte(hash), []byte(key)) != nil {
		t.Fatal("hash does not verify")
	}
	code, err := packageConnectionCode("bot", key, "http://h:8000")
	if err != nil || !strings.HasPrefix(code, "banbot-connect:v1:") {
		t.Fatal(code, err)
	}
	body, _ := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(code, "banbot-connect:v1:"))
	var got map[string]string
	if json.Unmarshal(body, &got) != nil || got["u"] != "bot" || got["k"] != key || got["h"] != "http://h:8000" {
		t.Fatalf("bad payload %s", body)
	}
	code, _ = packageConnectionCode("bot", key, "")
	body, _ = base64.RawURLEncoding.DecodeString(strings.TrimPrefix(code, "banbot-connect:v1:"))
	if strings.Contains(string(body), `"h"`) {
		t.Fatal("empty address must be omitted")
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

func TestPackageZipContentsAndPermissions(t *testing.T) {
	for _, target := range []string{"linux", "windows"} {
		t.Run(target, func(t *testing.T) {
			dir := t.TempDir()
			params := testPackageParams(t, packageRequest{OS: target, Arch: "amd64", IncludeSecrets: true, ServerHost: "h.example.com",
				Turnstile: &packageTurnstile{SiteKey: "0xSITE", SecretKey: "0xSECRET"}})
			res, err := buildPackageConfig(packageTestConfig, params)
			if err != nil {
				t.Fatal(err)
			}
			bin := filepath.Join(dir, "bin")
			if err := os.WriteFile(bin, []byte("fake-binary"), 0o644); err != nil {
				t.Fatal(err)
			}
			binName := "banbot"
			if target == "windows" {
				binName += ".exe"
			}
			dst := filepath.Join(dir, "out.zip")
			size, err := writePackageZip(dst, packageZipInput{Req: params.Request, Binary: bin, BinaryName: binName, Generated: res,
				Built: params.Now})
			if err != nil || size == 0 {
				t.Fatal(size, err)
			}
			if _, err := os.Stat(dst + ".part"); !os.IsNotExist(err) {
				t.Fatal("part file must be gone")
			}
			files := readTestZip(t, dst)
			for name, f := range files {
				if !strings.HasPrefix(name, "banbot-live/") || strings.Contains(name, "..") || strings.HasPrefix(name, "/") || strings.Contains(name, "\\") {
					t.Fatalf("unsafe entry %q", name)
				}
				mode := f.Mode().Perm()
				switch {
				case strings.HasSuffix(name, "/"):
				case strings.HasSuffix(name, ".sh") || strings.HasSuffix(name, "/banbot") || strings.HasSuffix(name, "/banbot.exe"):
					if mode != 0o755 {
						t.Fatalf("%s mode %o", name, mode)
					}
				case strings.HasSuffix(name, "config.yml") || strings.HasSuffix(name, "config.local.yml"):
					if mode != 0o600 {
						t.Fatalf("%s mode %o", name, mode)
					}
				default:
					if mode != 0o644 {
						t.Fatalf("%s mode %o", name, mode)
					}
				}
			}
			want := []string{"banbot-live/" + binName, "banbot-live/config.yml", "banbot-live/config.local.yml", "banbot-live/data/",
				"banbot-live/README.zh-CN.md", "banbot-live/README.en-US.md", "banbot-live/MANIFEST.json", "banbot-live/SHA256SUMS"}
			if target == "windows" {
				want = append(want, "banbot-live/start.bat", "banbot-live/install-service.ps1", "banbot-live/env.bat.example")
			} else {
				want = append(want, "banbot-live/start.sh", "banbot-live/banbot.service", "banbot-live/install-service.sh", "banbot-live/banbot.env.example")
			}
			for _, name := range want {
				if files[name] == nil {
					t.Fatalf("missing %s; have %v", name, len(files))
				}
			}
			if target == "windows" && !strings.Contains(zipText(t, files["banbot-live/start.bat"]), "\r\n") {
				t.Fatal("batch script needs CRLF")
			}
			// SHA256SUMS matches the content of every listed file.
			for _, line := range strings.Split(strings.TrimSpace(zipText(t, files["banbot-live/SHA256SUMS"])), "\n") {
				parts := strings.SplitN(line, "  ", 2)
				sum := sha256.Sum256([]byte(zipText(t, files["banbot-live/"+parts[1]])))
				if hex.EncodeToString(sum[:]) != parts[0] {
					t.Fatalf("checksum mismatch for %s", parts[1])
				}
			}
			var manifest packageManifest
			if err := json.Unmarshal([]byte(zipText(t, files["banbot-live/MANIFEST.json"])), &manifest); err != nil ||
				manifest.OS != target || manifest.Version == "" || len(manifest.Files) < 6 {
				t.Fatalf("bad manifest %+v %v", manifest, err)
			}
			// The credential file is the only place with real secrets; READMEs and
			// scripts never contain them or any access key.
			for name, f := range files {
				if strings.HasSuffix(name, "/") || name == "banbot-live/config.local.yml" || name == "banbot-live/"+binName {
					continue
				}
				text := zipText(t, f)
				for _, secret := range []string{"live-api-key-1", "db-password-1", "0xSECRET", "bbk_"} {
					if name == "banbot-live/MANIFEST.json" || name == "banbot-live/SHA256SUMS" {
						break
					}
					if strings.Contains(text, secret) && !(secret == "bbk_" && strings.Contains(name, "README")) {
						t.Fatalf("%s contains %q", name, secret)
					}
				}
			}
			if !strings.Contains(zipText(t, files["banbot-live/README.zh-CN.md"]), "警告") {
				t.Fatal("include_secrets README needs the warning")
			}
		})
	}
}

func TestPackageZipNameGuard(t *testing.T) {
	for _, name := range []string{"", "../x", "/etc/passwd", "a/../../x", "a\\b", "./x", "a//b"} {
		if _, err := packageZipName(name); err == nil {
			t.Fatalf("%q must be rejected", name)
		}
	}
}

func newPackageTestServer(t *testing.T) (*DevServer, *fiber.App, string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.yml"), []byte(packageTestConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	s := newTestDevServer(dir)
	// A build goroutine keeps removing its work directory and writing the task
	// center after its status turns terminal; let it return before t.TempDir
	// is deleted (cleanups run last-in first-out).
	t.Cleanup(s.packages.running.Wait)
	app := fiber.New()
	s.regPackageAPI(app.Group("/api/dev"))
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

func waitPackage(t *testing.T, app *fiber.App, id, state string) packageStatus {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		code, _, raw := packageGet(t, app, "/api/dev/deploy_package_status?id="+id)
		var rsp struct{ Data packageStatus }
		if code == 200 && json.Unmarshal(raw, &rsp) == nil && rsp.Data.State == state {
			return rsp.Data
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("task %s never reached %s", id, state)
	return packageStatus{}
}

func fakeBuild(_ context.Context, goos, goarch, out string) (string, error) {
	return "", os.WriteFile(out, []byte("binary-"+goos+"-"+goarch), 0o755)
}

func TestDeployPackageEndToEnd(t *testing.T) {
	s, app, dir := newPackageTestServer(t)
	s.packages.build = fakeBuild
	code, raw := packagePost(t, app, `{"os":"windows","arch":"arm64","server_host":"bot.example.com","port":8123,"username":"alice","include_secrets":false,"turnstile":{"site_key":"0xSITE","secret_key":"0xSECRET"}}`)
	if code != 200 {
		t.Fatalf("%d %s", code, raw)
	}
	var created struct {
		Data struct {
			TaskID string        `json:"task_id"`
			Access packageAccess `json:"access"`
		}
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatal(err)
	}
	access := created.Data.Access
	if access.Username != "alice" || !strings.HasPrefix(access.Key, "bbk_") || access.AddressHint != "http://bot.example.com:8123" ||
		!strings.HasPrefix(access.ConnectionCode, "banbot-connect:v1:") {
		t.Fatalf("bad access %+v", access)
	}
	status := waitPackage(t, app, created.Data.TaskID, "ready")
	if status.Progress != 1 || status.Size == 0 || !strings.HasPrefix(status.FileName, "banbot-live-windows-arm64-") ||
		!strings.HasSuffix(status.FileName, ".zip") || status.DownloadURL != "/api/dev/deploy_package_file?id="+created.Data.TaskID {
		t.Fatalf("bad status %+v", status)
	}
	// The plaintext key is only in the creation response.
	_, _, statusRaw := packageGet(t, app, "/api/dev/deploy_package_status?id="+created.Data.TaskID)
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
	entries, _ := os.ReadDir(filepath.Join(dir, packageDirName))
	if len(entries) != 1 || entries[0].Name() != created.Data.TaskID+".zip" {
		t.Fatalf("leftover files: %v", entries)
	}
	if info, _ := os.Stat(filepath.Join(dir, packageDirName)); info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("package directory must be private, mode %o", info.Mode().Perm())
	}
}

func TestDeployPackageValidationAndMethods(t *testing.T) {
	s, app, _ := newPackageTestServer(t)
	s.packages.build = fakeBuild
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
	if code, _ := packagePost(t, app, `{"os":"linux","arch":"amd64","padding":"`+strings.Repeat("x", packageBodyLimit)+`"}`); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body: %d", code)
	}
}

func TestDeployPackageSingleBuildAndCancel(t *testing.T) {
	s, app, _ := newPackageTestServer(t)
	started, release := make(chan struct{}), make(chan struct{})
	s.packages.build = func(ctx context.Context, goos, goarch, out string) (string, error) {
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
	var created struct {
		Data struct {
			TaskID string `json:"task_id"`
		}
	}
	_ = json.Unmarshal(raw, &created)
	<-started
	if code, raw := packagePost(t, app, `{"os":"linux","arch":"amd64"}`); code != http.StatusConflict {
		t.Fatalf("second build must be refused with 409, got %d %s", code, raw)
	}
	if st := waitPackage(t, app, created.Data.TaskID, "building"); st.Progress <= 0 || st.Progress >= 1 {
		t.Fatalf("progress %v", st.Progress)
	}
	// Not downloadable while building.
	if code, _, _ := packageGet(t, app, "/api/dev/deploy_package_file?id="+created.Data.TaskID); code != 404 {
		t.Fatalf("building task download: %d", code)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/dev/deploy_package_cancel?id="+created.Data.TaskID, nil)
	if rsp, err := app.Test(req, -1); err != nil || rsp.StatusCode != 200 {
		t.Fatalf("cancel failed: %v %v", err, rsp)
	}
	st := waitPackage(t, app, created.Data.TaskID, "failed")
	if st.Error != "cancelled" {
		t.Fatalf("unexpected error %q", st.Error)
	}
	// The slot is free again afterwards.
	s.packages.build = fakeBuild
	deadline := time.Now().Add(5 * time.Second)
	for {
		code, raw := packagePost(t, app, `{"os":"linux","arch":"amd64"}`)
		if code == 200 {
			var again struct {
				Data struct {
					TaskID string `json:"task_id"`
				}
			}
			_ = json.Unmarshal(raw, &again)
			waitPackage(t, app, again.Data.TaskID, "ready")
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
	s.packages.build = func(context.Context, string, string, string) (string, error) {
		return "main.go:3: undefined: foo\napi_key=SUPERSECRETVALUE\n", errors.New("exit status 1")
	}
	_, raw := packagePost(t, app, `{"os":"linux","arch":"amd64"}`)
	var created struct {
		Data struct {
			TaskID string `json:"task_id"`
		}
	}
	_ = json.Unmarshal(raw, &created)
	st := waitPackage(t, app, created.Data.TaskID, "failed")
	if !strings.Contains(st.Error, "undefined: foo") || strings.Contains(st.Error, "SUPERSECRETVALUE") {
		t.Fatalf("unexpected error %q", st.Error)
	}
	if code, _, _ := packageGet(t, app, "/api/dev/deploy_package_file?id="+created.Data.TaskID); code != 404 {
		t.Fatalf("failed task download: %d", code)
	}
}

func TestDeployPackageDownloadPathSafety(t *testing.T) {
	s, app, dir := newPackageTestServer(t)
	s.packages.build = fakeBuild
	if err := os.WriteFile(filepath.Join(dir, "secret.zip"), []byte("top secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"../secret", "..%2Fsecret", "../../secret.zip", "", "abcdefghijklmnopqrstuvwxyz", "ABCDEFGHIJKLMNOPQRSTUVWXYZ", strings.Repeat("a", 200)} {
		if code, _, body := packageGet(t, app, "/api/dev/deploy_package_file?id="+id); code != 404 || bytes.Contains(body, []byte("top secret")) {
			t.Fatalf("id %q -> %d", id, code)
		}
		if code, _, _ := packageGet(t, app, "/api/dev/deploy_package_status?id="+id); code != 404 {
			t.Fatalf("status id %q -> %d", id, code)
		}
	}
	// A task whose stored path escaped the package directory is still refused.
	s.packages.add(&packageTask{id: "abcdefghijklmnopqrstuvwxyz", created: time.Now(), path: filepath.Join(dir, "secret.zip"),
		status: packageStatus{State: "ready", FileName: "x.zip"}})
	if code, _, body := packageGet(t, app, "/api/dev/deploy_package_file?id=abcdefghijklmnopqrstuvwxyz"); code != 404 || bytes.Contains(body, []byte("top secret")) {
		t.Fatalf("escaped path served: %d", code)
	}
}

func TestDeployPackageCleanup(t *testing.T) {
	s, _, dir := newPackageTestServer(t)
	pkg := filepath.Join(dir, packageDirName)
	if err := os.MkdirAll(filepath.Join(pkg, ".work-old"), 0o700); err != nil {
		t.Fatal(err)
	}
	old, fresh := filepath.Join(pkg, "old.zip"), filepath.Join(pkg, "fresh.zip")
	for _, p := range []string{old, fresh} {
		if err := os.WriteFile(p, []byte("z"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	past := time.Now().Add(-25 * time.Hour)
	for _, p := range []string{old, filepath.Join(pkg, ".work-old")} {
		if err := os.Chtimes(p, past, past); err != nil {
			t.Fatal(err)
		}
	}
	s.cleanPackages()
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatal("old package must be removed")
	}
	if _, err := os.Stat(filepath.Join(pkg, ".work-old")); !os.IsNotExist(err) {
		t.Fatal("old work dir must be removed")
	}
	if _, err := os.Stat(fresh); err != nil {
		t.Fatal("fresh package must stay")
	}
}
