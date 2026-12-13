package live

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/gofiber/fiber/v2"
)

const inspectTestReport = `{"node":"node-id","account":"acc","snapshot_at":"2026-12-05T12:00:00Z","findings":[{"code":"market_stale","count":1,"path":"/dash/exec"}],"unavailable":[{"code":"data_gap","count":1,"path":"/dash/series"}]}`

func TestInspectResultAuthorization(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(dashboard.InspectResultsEnv, dir)
	writeInspectTestResult(t, dir, "acc", strings.TrimSuffix(inspectTestReport, "}")+`,"summary":"private summary"}`)
	app, token := inspectTestApp(t, "acc", map[string]string{"acc": "guest", "other": "admin"})

	inspectTestRequest(t, app, "acc", "", "", http.StatusUnauthorized)
	inspectTestRequest(t, app, "acc", "invalid-token", "", http.StatusUnauthorized)
	inspectTestRequest(t, app, "", token, "acc", http.StatusBadRequest)
	inspectTestRequest(t, app, "unassigned", token, "acc", http.StatusForbidden)
	inspectTestRequest(t, app, "other", token, "acc", http.StatusForbidden)
	body := inspectTestRequest(t, app, "acc", token, "other", http.StatusOK)
	checkInspectJSON(t, `{"available":true,"report":`+inspectTestReport+`}`, body)
}

func TestInspectResultUsesHashedFilenameAndReadsLatest(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "results")
	checkInspectError(t, os.Mkdir(dir, 0700))
	const account = "../escape"
	app, token := inspectTestApp(t, "", map[string]string{account: "guest"})
	report, err := json.Marshal(account)
	checkInspectError(t, err)
	payload := strings.Replace(inspectTestReport, `"acc"`, string(report), 1)
	checkInspectError(t, os.WriteFile(filepath.Join(parent, "escape.json"), []byte(payload), 0600))

	for _, selectedDir := range []string{"", dir} {
		t.Setenv(dashboard.InspectResultsEnv, selectedDir)
		body := inspectTestRequest(t, app, account, token, "", http.StatusOK)
		checkInspectJSON(t, `{"available":false}`, body)
	}
	for _, node := range []string{"first", "second"} {
		latest := strings.Replace(payload, "node-id", node, 1)
		writeInspectTestResult(t, dir, account, latest)
		body := inspectTestRequest(t, app, account, token, "", http.StatusOK)
		checkInspectJSON(t, `{"available":true,"report":`+latest+`}`, body)
	}
}

func TestInspectResultRejectsUnsafeOrInvalidFiles(t *testing.T) {
	app, token := inspectTestApp(t, "", map[string]string{"acc": "guest"})
	for _, tc := range []struct {
		name    string
		payload string
	}{
		{"malformed JSON", `{"account":"acc","secret-path":`},
		{"trailing JSON", inspectTestReport + `{}`},
		{"null report", "null"},
		{"incomplete report", `{"account":"acc"}`},
		{"invalid timestamp", strings.Replace(inspectTestReport, "2026-12-05T12:00:00Z", "invalid", 1)},
		{"other account", strings.Replace(inspectTestReport, `"acc"`, `"other"`, 1)},
		{"oversized", inspectTestReport + strings.Repeat(" ", dashboard.MaxInspectResultBytes)},
		{"symlink outside results", ""},
		{"symlink inside results", ""},
		{"directory", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv(dashboard.InspectResultsEnv, dir)
			path := inspectTestPath(dir, "acc")
			switch tc.name {
			case "directory":
				checkInspectError(t, os.Mkdir(path, 0700))
			case "symlink outside results", "symlink inside results":
				target := "report.json"
				targetPath := filepath.Join(dir, target)
				if tc.name == "symlink outside results" {
					target = filepath.Join(t.TempDir(), target)
					targetPath = target
				}
				checkInspectError(t, os.WriteFile(targetPath, []byte(inspectTestReport), 0600))
				checkInspectError(t, os.Symlink(target, path))
			default:
				writeInspectTestResult(t, dir, "acc", tc.payload)
			}
			body := inspectTestRequest(t, app, "acc", token, "", http.StatusInternalServerError)
			if !strings.Contains(body, "inspector result unavailable") ||
				strings.Contains(body, dir) || strings.Contains(body, "secret-path") || strings.Contains(body, "node-id") {
				t.Fatalf("expected a generic error, got %s", body)
			}
		})
	}
}

func inspectTestApp(t *testing.T, defaultAccount string, roles map[string]string) (*fiber.App, string) {
	t.Helper()
	const secret = "inspect-api-test"
	deps := testHandlerDeps(t)
	deps.DefaultAccount = defaultAccount
	deps.Config = config.NewSnapshotWithDirs(&config.Config{
		Accounts: deps.AccountConfigs(),
		APIServer: &config.APIServerConfig{Users: []*config.UserConfig{
			{Username: "observer", AccRoles: roles},
		}},
	}, t.TempDir(), "")
	h := newAPIHandlers(deps)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	h.RegApiPub(app.Group("/api"))
	h.RegInspectAPI(app, h.AuthMiddleware(secret))
	token, err := access.CreateAuthToken("observer", secret, 1)
	checkInspectError(t, err)
	return app, token
}

func inspectTestRequest(t *testing.T, app *fiber.App, account, token, headerAccount string, status int) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/inspect_result?account="+url.QueryEscape(account), nil)
	if token != "" {
		req.Header.Set("X-Authorization", "Bearer "+token)
	}
	if headerAccount != "" {
		req.Header.Set("X-Account", headerAccount)
	}
	res, err := app.Test(req)
	checkInspectError(t, err)
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	checkInspectError(t, err)
	if res.StatusCode != status {
		t.Fatalf("expected status %d, got %d with body %s", status, res.StatusCode, body)
	}
	if cache := res.Header.Get("Cache-Control"); status != http.StatusUnauthorized && cache != "no-store" {
		t.Fatalf("expected Cache-Control: no-store, got %q", cache)
	}
	return string(body)
}

func checkInspectJSON(t *testing.T, want, got string) {
	t.Helper()
	var expected, actual any
	checkInspectError(t, json.Unmarshal([]byte(want), &expected))
	checkInspectError(t, json.Unmarshal([]byte(got), &actual))
	if !reflect.DeepEqual(expected, actual) {
		t.Fatalf("expected %s, got %s", want, got)
	}
}

func checkInspectError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func inspectTestPath(dir, account string) string {
	return filepath.Join(dir, fmt.Sprintf("%x.json", sha256.Sum256([]byte(account))))
}

func writeInspectTestResult(t *testing.T, dir, account, payload string) {
	t.Helper()
	checkInspectError(t, os.WriteFile(inspectTestPath(dir, account), []byte(payload), 0600))
}
