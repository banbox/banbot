package live

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/safeguard"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

func TestConfigEditPreviewAndCommit(t *testing.T) {
	dir := t.TempDir()
	deps := testHandlerDeps(t)
	deps.Accounts.Map()["other"] = &config.AccountConfig{}
	deps.Accounts.Map()["read-only"] = &config.AccountConfig{NoTrade: true}
	cfg := &config.Config{
		Name: "test", ShowLangCode: "zh-CN", DisplayTimezone: "UTC",
		APIServer: &config.APIServerConfig{
			JWTSecretKey: "test-secret",
			Users: []*config.UserConfig{
				{Username: "operator", AccRoles: map[string]string{"acc": "admin", "other": "admin", "read-only": "admin"}},
				{Username: "another", AccRoles: map[string]string{"acc": "admin"}},
				{Username: "reader", AccRoles: map[string]string{"acc": "guest"}},
			},
		},
		Database: &config.DatabaseConfig{Url: "must-not-leak"},
	}
	deps.Config = config.NewSnapshotWithDirs(cfg, dir, "")
	h := newAPIHandlers(deps)
	path := h.ConfigEditPath(cfg, "acc")
	app := fiber.New()
	h.RegApiBiz(app.Group("/api/bot", h.AuthMiddleware(cfg.APIServer.JWTSecretKey)))
	tokens := map[string]string{}
	for _, u := range cfg.APIServer.Users {
		token, err := access.CreateAuthToken(u.Username, cfg.APIServer.JWTSecretKey, 1)
		if err != nil {
			t.Fatal(err)
		}
		tokens[u.Username] = token
	}
	call := func(route, actor, account, body string, status int) []byte {
		t.Helper()
		method := fiber.MethodPost
		if body == "" {
			method = fiber.MethodGet
		}
		res := configEditTestRequest(t, app, method, "/api/bot"+route, account, tokens[actor], body, status)
		if bytes.Contains(res, []byte("must-not-leak")) || bytes.Contains(res, []byte(cfg.APIServer.JWTSecretKey)) {
			t.Fatalf("configuration secret leaked in %s", route)
		}
		return res
	}
	preview := func(value string) string {
		t.Helper()
		raw := call("/config_edit_preview", "operator", "acc", `{"changes":{"display_timezone":"`+value+`"}}`, 200)
		var reply struct {
			ID   string                     `json:"preview_id"`
			Diff []safeguard.ConfigEditDiff `json:"diff"`
		}
		if err := json.Unmarshal(raw, &reply); err != nil || reply.ID == "" ||
			len(reply.Diff) != 1 || reply.Diff[0] != (safeguard.ConfigEditDiff{Field: "display_timezone", Before: "UTC", After: value}) {
			t.Fatalf("invalid preview: %s", raw)
		}
		return reply.ID
	}
	call("/config_edit", "", "acc", "", 401)
	reader := call("/config_edit", "reader", "acc", "", 200)
	if !bytes.Contains(reader, []byte(`"can_write":false`)) || bytes.Contains(reader, []byte("overlay")) ||
		!bytes.Contains(reader, []byte(`"restart_state":"unavailable"`)) {
		t.Fatalf("unexpected reader response: %s", reader)
	}
	call("/config_edit_preview", "reader", "acc", "{}", 403)
	call("/config_edit_preview", "operator", "read-only", "{}", 403)
	call("/config_edit_preview", "operator", "elsewhere", "{}", 403)
	for _, body := range []string{
		`{"changes":{"api_server.jwt_secret_key":"must-not-leak"}}`,
		`{"changes":{"display_timezone":"Invalid/Must-Not-Leak"}}`,
		`{"changes":{"show_lang_code":3}}`,
		`{"changes":{"display_timezone":"UTC"}}`,
		`{"changes":{"show_lang_code":null}}`,
		`{"changes":{"show_lang_code":"en-US"},"path":"/tmp/untrusted"}`,
	} {
		call("/config_edit_preview", "operator", "acc", body, 400)
	}
	id := preview("Asia/Shanghai")
	stale := preview("Europe/London")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("preview wrote a file: %v", err)
	}
	body := func(id, key string) string { return fmtConfigApply(id, key) }
	call("/config_edit_apply", "operator", "acc", body(id, ""), 400)
	call("/config_edit_apply", "reader", "acc", body(id, "try"), 403)
	call("/config_edit_apply", "another", "acc", body(id, "try"), 409)
	call("/config_edit_apply", "operator", "other", body(id, "try"), 409)
	call("/config_edit_apply", "operator", "acc", body(id, "config-edit-key"), 200)
	edited := call("/config_edit", "operator", "acc", "", 200)
	if !bytes.Contains(edited, []byte(`"overlay":"@`+filepath.Base(path)+`"`)) ||
		!bytes.Contains(edited, []byte(`"restart_state":"differs_from_running"`)) ||
		bytes.Contains(edited, []byte(dir)) {
		t.Fatalf("unexpected saved overlay response: %s", edited)
	}
	call("/config_edit_apply", "operator", "acc", body(stale, "config-edit-key"), 409)
	call("/config_edit_apply", "operator", "acc", body(stale, "another-idempotency-key"), 409)

	first, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// A new handler has no in-memory preview. The committed receipt still deduplicates.
	app = fiber.New()
	h.RegApiBiz(app.Group("/api/bot", h.AuthMiddleware(cfg.APIServer.JWTSecretKey)))
	replay := call("/config_edit_apply", "operator", "acc", body(id, "config-edit-key"), 200)
	if !bytes.Contains(replay, []byte(`"idempotent":true`)) {
		t.Fatalf("replay did not return the existing receipt: %s", replay)
	}
	overlay, err := safeguard.ReadConfigEditOverlay(path)
	if err != nil || !bytes.Equal(overlay.Raw, first) || len(overlay.Audit) != 1 ||
		overlay.Audit[0].Actor != "operator" || overlay.Audit[0].Account != "acc" || strings.Contains(string(first), "config-edit-key") {
		t.Fatalf("unexpected committed overlay or audit: %s (%v)", first, err)
	}
	language := call("/config_edit_preview", "operator", "acc", `{"changes":{"show_lang_code":"en-US"}}`, 200)
	var reply struct {
		ID string `json:"preview_id"`
	}
	if err := json.Unmarshal(language, &reply); err != nil {
		t.Fatal(err)
	}
	call("/config_edit_apply", "operator", "acc", body(reply.ID, "language-key"), 200)
	basePath := filepath.Join(dir, "config.yml")
	const base = "time_start: '20240101'\ndisplay_timezone: UTC\nshow_lang_code: zh-CN\n"
	if err := os.WriteFile(basePath, []byte(base), 0600); err != nil {
		t.Fatal(err)
	}
	spec, loadErr := config.LoadRunSpec(&config.CmdArgs{
		DataDir: dir, Configs: []string{"@" + filepath.Base(path)},
	}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if spec.Location().String() != "Asia/Shanghai" || spec.Config().Root.ShowLangCode != "en-US" ||
		h.Deps.Config.Location().String() != "UTC" || h.ConfigView().ShowLangCode != "zh-CN" {
		t.Fatal("overlay must load at restart and preserve the running snapshot")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"display_timezone", "show_lang_code"} {
		if origin, ok := spec.Origin(field); !ok || origin.Kind != "file" || origin.Source != resolved {
			t.Fatalf("wrong startup source for %s: %+v", field, origin)
		}
	}
	original, err := os.ReadFile(basePath)
	if err != nil || string(original) != base {
		t.Fatalf("base configuration changed: %s (%v)", original, err)
	}
}

func TestConfigEditWriteFailureAndExpiredPreview(t *testing.T) {
	path := filepath.Join(t.TempDir(), "overlay.yml")
	original := []byte("display_timezone: UTC\n")
	if err := os.WriteFile(path, original, 0600); err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("A", safeguard.ConfigPreviewIDSize)
	editor := &safeguard.ConfigEditor{
		Previews: map[string]safeguard.ConfigEditPreview{
			id: {Actor: "admin", Account: "acc", Expires: time.Now().Add(time.Minute),
				Revision: sha256.Sum256(original),
				Diff:     []safeguard.ConfigEditDiff{{Field: "display_timezone", Before: "UTC", After: "Europe/London"}}},
		},
		Write: func(string, []byte, []byte) *errs.Error {
			return errs.NewMsg(errs.CodeIOWriteFail, "mock write failure (private path)")
		},
	}
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	app.Post("/apply", func(c *fiber.Ctx) error {
		overlay, err := safeguard.ReadConfigEditOverlay(path)
		if err != nil {
			return err
		}
		var in safeguard.ConfigEditApplyIn
		if err := json.Unmarshal(c.Body(), &in); err != nil {
			return err
		}
		out, err := editor.Apply(in, "admin", "acc", path, overlay)
		if err != nil {
			return err
		}
		return c.JSON(out)
	})
	body := fmtConfigApply(id, "key")
	failed := configEditTestRequest(t, app, fiber.MethodPost, "/apply", "acc", "", body, 500)
	if bytes.Contains(failed, []byte("private path")) {
		t.Fatal("internal storage error leaked")
	}
	overlay, err := safeguard.ReadConfigEditOverlay(path)
	if err != nil || !bytes.Equal(overlay.Raw, original) || len(overlay.Audit) != 0 {
		t.Fatalf("failed write changed file or audit: %s (%v)", overlay.Raw, err)
	}
	preview := editor.Previews[id]
	preview.Expires = time.Now().Add(-time.Minute)
	editor.Previews[id] = preview
	configEditTestRequest(t, app, fiber.MethodPost, "/apply", "acc", "", body, 409)
}

func fmtConfigApply(id, key string) string {
	raw, _ := json.Marshal(map[string]string{"preview_id": id, "idempotency_key": key})
	return string(raw)
}

func configEditTestRequest(t *testing.T, app *fiber.App, method, route, account, token, body string, status int) []byte {
	t.Helper()
	req := httptest.NewRequest(method, route, strings.NewReader(body))
	req.Header.Set("X-Account", account)
	req.Header.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSON)
	if token != "" {
		req.Header.Set("X-Authorization", "Bearer "+token)
	}
	res, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != status {
		t.Fatalf("%s %s = %d %s (%v), want %d", method, route, res.StatusCode, data, err, status)
	}
	return data
}
