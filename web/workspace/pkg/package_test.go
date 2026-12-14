package pkg

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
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

func testPackageParams(t *testing.T, req Request) ConfigParams {
	t.Helper()
	if err := req.Normalize(); err != nil {
		t.Fatal(err)
	}
	hash, err := bcrypt.GenerateFromPassword([]byte("bbk_test"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	return ConfigParams{Request: req, PasswordHash: string(hash), JWTSecret: strings.Repeat("j", 64),
		Now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
}

func TestPackageConfigWithoutSecrets(t *testing.T) {
	params := testPackageParams(t, Request{OS: "linux", Arch: "amd64", ServerHost: "bot.example.com", Port: 8123})
	res, err := BuildConfig(packageTestConfig, params)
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
	gen := func(req Request) map[string]any {
		t.Helper()
		res, err := BuildConfig(packageTestConfig, testPackageParams(t, req))
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		if err := yaml.Unmarshal(res.Config, &doc); err != nil {
			t.Fatal(err)
		}
		return doc["api_server"].(map[string]any)
	}
	base := Request{OS: "linux", Arch: "amd64"}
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
	req.Turnstile = &Turnstile{SiteKey: "0xSITE"}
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
	for i, bad := range []Request{
		{OS: "linux", Arch: "amd64", Captcha: "recaptcha"},
		{OS: "linux", Arch: "amd64", Captcha: "pow", Turnstile: &Turnstile{SiteKey: "0xSITE"}},
		{OS: "linux", Arch: "amd64", Captcha: "turnstile"},
	} {
		if err := bad.Normalize(); err == nil {
			t.Fatalf("case %d should be rejected", i)
		}
	}
}

func TestPackageConfigLoadsWithSecretsFile(t *testing.T) {
	dir := t.TempDir()
	params := testPackageParams(t, Request{OS: "linux", Arch: "arm64", IncludeSecrets: true,
		Turnstile: &Turnstile{SiteKey: "0xSITE", SecretKey: "0xSECRET"}})
	res, err := BuildConfig(packageTestConfig, params)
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
	spec, loadErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, Env: config.EnvExpandAll(), DataDir: dir, Configs: []string{main, local}}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	root := spec.View()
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
	params := testPackageParams(t, Request{OS: "windows", Arch: "amd64", Turnstile: &Turnstile{SiteKey: "0xSITE"}})
	res, err := BuildConfig(packageTestConfig, params)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("BANBOT_ACCOUNTS_LIVE_PROD_API_KEY", "env-key")
	t.Setenv("BANBOT_ACCOUNTS_LIVE_PROD_API_SECRET", "env-secret")
	t.Setenv("BANBOT_RPC_CHANNELS_TG_TOKEN", "env-token")
	t.Setenv("BANBOT_DATABASE_URL", "postgresql://u:p@h:1/db")
	t.Setenv(packageTurnstileEnv, "ts-secret")
	main := filepath.Join(dir, "config.yml")
	if err := os.WriteFile(main, res.Config, 0o600); err != nil {
		t.Fatal(err)
	}
	spec, loadErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, Env: config.EnvExpandAll(), DataDir: dir, Configs: []string{main}}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	root := spec.View()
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
	params := testPackageParams(t, Request{OS: "linux", Arch: "amd64"})
	for name, raw := range map[string]string{
		"no accounts":  "markets: {crypto: {venue: demo}}\n",
		"no broker":    "markets: {research: {data: demo}}\naccounts: {a: {}}\n",
		"no markets":   "accounts: {a: {}}\n",
		"all no_trade": "markets: {crypto: {venue: demo}}\naccounts: {a: {no_trade: true}}\n",
		"bad yaml":     "a: [",
	} {
		if _, err := BuildConfig(raw, params); err == nil {
			t.Fatalf("%s: expected error", name)
		}
	}
}

func TestPackageRequestValidation(t *testing.T) {
	ok := Request{OS: "Linux", Arch: "ARM64", ServerHost: "2001:db8::1", Port: 0}
	if err := ok.Normalize(); err != nil || ok.Port != 8000 || ok.Username != "bot" || ok.Role != "trade" ||
		ok.ServerHost != "[2001:db8::1]" || packageAddress(ok.ServerHost, 8000) != "http://[2001:db8::1]:8000" {
		t.Fatalf("defaults wrong: %v %+v", err, ok)
	}
	bad := []Request{
		{OS: "darwin", Arch: "amd64"}, {OS: "linux", Arch: "386"}, {OS: "linux", Arch: "amd64", Port: 70000},
		{OS: "linux", Arch: "amd64", Port: -1}, {OS: "linux", Arch: "amd64", ServerHost: "http://x.com"},
		{OS: "linux", Arch: "amd64", ServerHost: "x.com:80"}, {OS: "linux", Arch: "amd64", ServerHost: "a b"},
		{OS: "linux", Arch: "amd64", ServerHost: "x.com/path"}, {OS: "linux", Arch: "amd64", ServerHost: "-x.com"},
		{OS: "linux", Arch: "amd64", Username: "a b"}, {OS: "linux", Arch: "amd64", Username: "../x"},
		{OS: "linux", Arch: "amd64", Username: strings.Repeat("a", 33)}, {OS: "linux", Arch: "amd64", Role: "root"},
		{OS: "linux", Arch: "amd64", Turnstile: &Turnstile{SecretKey: "only-secret"}},
		{OS: "linux", Arch: "amd64", Turnstile: &Turnstile{SiteKey: "a b"}},
	}
	for i, req := range bad {
		if err := req.Normalize(); err == nil {
			t.Fatalf("case %d should be rejected: %+v", i, req)
		}
	}
	for _, host := range []string{"example.com", "10.0.0.1", "bot-1.example.co.uk"} {
		req := Request{OS: "windows", Arch: "amd64", ServerHost: host}
		if err := req.Normalize(); err != nil {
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
			params := testPackageParams(t, Request{OS: target, Arch: "amd64", IncludeSecrets: true, ServerHost: "h.example.com",
				Turnstile: &Turnstile{SiteKey: "0xSITE", SecretKey: "0xSECRET"}})
			res, err := BuildConfig(packageTestConfig, params)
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
			size, err := WriteZip(dst, ZipInput{Req: params.Request, Binary: bin, BinaryName: binName, Generated: res,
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
