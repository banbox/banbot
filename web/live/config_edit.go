package live

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
	"gopkg.in/yaml.v3"
)

const (
	configEditFileLimit = 1 << 20
	configPreviewLimit  = 128
	configPreviewTTL    = 10 * time.Minute
	configAuditPrefix   = "# config_edit "
	configPreviewIDSize = 26
)

var configZoneName = regexp.MustCompile(`^[A-Za-z0-9_+/-]{1,128}$`)

type configEditDiff struct {
	Field  string `json:"field"`
	Before string `json:"before"`
	After  string `json:"after"`
}

type configEditPreview struct {
	actor, account string
	revision       [32]byte
	diff           []configEditDiff
	expires        time.Time
}

type configEditAudit struct {
	TimeMS  int64    `json:"time_ms"`
	Source  string   `json:"source"`
	Action  string   `json:"action"`
	Actor   string   `json:"actor"`
	Account string   `json:"account"`
	Fields  []string `json:"fields"`
	KeyHash string   `json:"key_hash"`
	Preview string   `json:"preview_id"`
}

type configEditOverlay struct {
	raw    []byte
	values map[string]string
	audit  []configEditAudit
}

type configEditor struct {
	mu       sync.Mutex
	previews map[string]configEditPreview
	write    func(string, []byte, []byte) *errs.Error
}

func (h *apiHandlers) regConfigEditAPI(api fiber.Router) {
	editor := &configEditor{previews: make(map[string]configEditPreview), write: config.WriteConfigAtomic}
	api.Get("/config_edit", h.configEditHandler(editor, "read"))
	api.Post("/config_edit_preview", h.configEditHandler(editor, "preview"))
	api.Post("/config_edit_apply", h.configEditHandler(editor, "apply"))
}

func (h *apiHandlers) configEditHandler(editor *configEditor, action string) fiber.Handler {
	return func(c *fiber.Ctx) error {
		c.Set(fiber.HeaderCacheControl, "no-store")
		return wrapAccount(c, func(account string) error {
			cfg := h.configView()
			if cfg == nil {
				return fiber.NewError(fiber.StatusServiceUnavailable, "runtime configuration is unavailable")
			}
			location, _ := h.displayLocation("")
			running := map[string]string{"display_timezone": "Local", "show_lang_code": "zh-CN"}
			if location != nil && validConfigEditValue("display_timezone", location.String()) {
				running["display_timezone"] = location.String()
			}
			if validConfigEditValue("show_lang_code", cfg.ShowLangCode) {
				running["show_lang_code"] = cfg.ShowLangCode
			}

			actor, _ := c.Locals("user").(string)
			roles, _ := c.Locals("accounts").(map[string]string)
			isAdmin := actor != "" && strings.EqualFold(roles[account], "admin")
			if !isAdmin && action != "read" {
				return fiber.NewError(fiber.StatusForbidden, "administrator role required")
			}
			path := ""
			if isAdmin {
				path = h.configEditPath(cfg, account)
			}
			if path == "" {
				if action == "read" {
					return c.JSON(fiber.Map{"can_write": false, "running": running,
						"provenance": settingsConfigOrigins(cfg, running, nil, false)})
				}
				return fiber.NewError(fiber.StatusForbidden, "restart override is unavailable for this account")
			}

			editor.mu.Lock()
			defer editor.mu.Unlock()
			overlay, err := readConfigEditOverlay(path)
			if err != nil {
				return fiber.NewError(fiber.StatusInternalServerError, "could not read the restart override")
			}
			switch action {
			case "preview":
				return editor.preview(c, actor, account, running, overlay)
			case "apply":
				return editor.apply(c, actor, account, path, overlay)
			default:
				name := "@" + filepath.Base(path)
				return c.JSON(fiber.Map{"can_write": true, "running": running, "saved": overlay.values, "overlay": name,
					"provenance": settingsConfigOrigins(cfg, running, overlay.values, true)})
			}
		})
	}
}

func (h *apiHandlers) configEditPath(cfg *config.Config, account string) string {
	if !h.runtime() || h.deps.Config == nil || h.deps.Config.DataDir == "" || cfg.APIServer == nil {
		return ""
	}
	if acct := h.deps.AccountConfigs()[account]; acct == nil || acct.NoTrade {
		return ""
	}
	// Only the operator-selected restart command consumes this account's overlay.
	identity, _ := json.Marshal([]any{cfg.Name, cfg.Env, cfg.MarketType, cfg.APIServer.BindIPAddr, cfg.APIServer.Port, account})
	digest := sha256.Sum256(identity)
	dir, err := filepath.Abs(h.deps.Config.DataDir)
	if err != nil {
		return ""
	}
	return filepath.Join(dir, fmt.Sprintf("ui-config-%x.yml", digest[:16]))
}

func validConfigEditValue(field, value string) bool {
	switch field {
	case "display_timezone":
		if !configZoneName.MatchString(value) {
			return false
		}
		_, err := time.LoadLocation(value)
		return err == nil
	case "show_lang_code":
		return value == "zh-CN" || value == "en-US"
	default:
		return false
	}
}

func decodeConfigEditJSON(c *fiber.Ctx, dst any) error {
	if len(c.Body()) > 4096 {
		return fiber.NewError(fiber.StatusBadRequest, "invalid configuration edit body")
	}
	dec := json.NewDecoder(bytes.NewReader(c.Body()))
	dec.DisallowUnknownFields()
	if dec.Decode(dst) != nil || dec.Decode(new(any)) != io.EOF {
		return fiber.NewError(fiber.StatusBadRequest, "invalid configuration edit body")
	}
	return nil
}

func readConfigEditOverlay(path string) (configEditOverlay, error) {
	result := configEditOverlay{values: make(map[string]string)}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	if !info.Mode().IsRegular() || info.Size() > configEditFileLimit {
		return result, errors.New("invalid restart override file")
	}
	file, err := os.Open(path)
	if err != nil {
		return result, err
	}
	defer file.Close()
	result.raw, err = io.ReadAll(io.LimitReader(file, configEditFileLimit+1))
	if err != nil || len(result.raw) > configEditFileLimit {
		return result, errors.New("could not read restart override file")
	}
	reader := yaml.NewDecoder(bytes.NewReader(result.raw))
	if reader.Decode(&result.values) != nil || reader.Decode(new(any)) != io.EOF || len(result.values) == 0 {
		return result, errors.New("invalid restart override YAML")
	}
	for field, value := range result.values {
		if !validConfigEditValue(field, value) {
			return result, errors.New("invalid restart override field")
		}
	}
	for line := range bytes.SplitSeq(result.raw, []byte{'\n'}) {
		if payload, ok := bytes.CutPrefix(line, []byte(configAuditPrefix)); ok {
			var record configEditAudit
			if err := json.Unmarshal(payload, &record); err != nil {
				return result, err
			}
			result.audit = append(result.audit, record)
		}
	}
	return result, nil
}

func (e *configEditor) preview(c *fiber.Ctx, actor, account string, running map[string]string, overlay configEditOverlay) error {
	var body struct {
		Changes map[string]string `json:"changes"`
	}
	if err := decodeConfigEditJSON(c, &body); err != nil {
		return err
	}
	diff := make([]configEditDiff, 0, len(running))
	for _, field := range slices.Sorted(maps.Keys(body.Changes)) {
		value := body.Changes[field]
		if !validConfigEditValue(field, value) {
			return fiber.NewError(fiber.StatusBadRequest, "field or value is outside the configuration allowlist")
		}
		before, exists := overlay.values[field]
		if !exists {
			before = running[field]
		}
		if before != value {
			diff = append(diff, configEditDiff{Field: field, Before: before, After: value})
		}
	}
	if len(diff) == 0 {
		return fiber.NewError(fiber.StatusBadRequest, "no configuration changes")
	}
	now := time.Now()
	for id, preview := range e.previews {
		if !now.Before(preview.expires) {
			delete(e.previews, id)
		}
	}
	if len(e.previews) >= configPreviewLimit {
		return fiber.NewError(fiber.StatusTooManyRequests, "too many active configuration previews")
	}
	id := rand.Text()
	e.previews[id] = configEditPreview{actor: strings.Clone(actor), account: strings.Clone(account),
		revision: sha256.Sum256(overlay.raw), diff: diff, expires: now.Add(configPreviewTTL)}
	return c.JSON(fiber.Map{"preview_id": id, "diff": diff, "restart_required": true})
}

func (e *configEditor) apply(c *fiber.Ctx, actor, account, path string, overlay configEditOverlay) error {
	var body struct {
		PreviewID      string `json:"preview_id"`
		IdempotencyKey string `json:"idempotency_key"`
	}
	if err := decodeConfigEditJSON(c, &body); err != nil {
		return err
	}
	if key := c.Get("Idempotency-Key"); key != "" {
		if body.IdempotencyKey != "" && body.IdempotencyKey != key {
			return fiber.NewError(fiber.StatusBadRequest, "idempotency keys differ")
		}
		body.IdempotencyKey = key
	}
	if len(body.PreviewID) != configPreviewIDSize || strings.TrimSpace(body.IdempotencyKey) == "" || len(body.IdempotencyKey) > 128 {
		return fiber.NewError(fiber.StatusBadRequest, "preview and idempotency key required")
	}
	identity, _ := json.Marshal([]string{actor, account, body.IdempotencyKey})
	keyHash := fmt.Sprintf("%x", sha256.Sum256(identity))
	for _, record := range overlay.audit {
		if record.KeyHash == keyHash {
			if record.Preview != body.PreviewID {
				return fiber.NewError(fiber.StatusConflict, "idempotency key was used for a different preview")
			}
			return c.JSON(fiber.Map{"idempotent": true, "restart_required": true})
		}
	}
	now := time.Now()
	preview, ok := e.previews[body.PreviewID]
	if !ok || preview.actor != actor || preview.account != account || !now.Before(preview.expires) {
		return fiber.NewError(fiber.StatusConflict, "configuration preview expired or unavailable")
	}
	if preview.revision != sha256.Sum256(overlay.raw) {
		return fiber.NewError(fiber.StatusConflict, "restart override changed after preview")
	}
	record := configEditAudit{TimeMS: now.UnixMilli(), Source: "web", Action: "config_edit",
		Actor: actor, Account: account, KeyHash: keyHash, Preview: body.PreviewID}
	for _, change := range preview.diff {
		overlay.values[change.Field] = change.After
		record.Fields = append(record.Fields, change.Field)
	}
	candidate, err := yaml.Marshal(overlay.values)
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "could not prepare the restart override")
	}
	// Commit the audit and edit together. The startup loader ignores the audit comments.
	for _, item := range append(overlay.audit, record) {
		line, err := json.Marshal(item)
		if err != nil {
			return fiber.NewError(fiber.StatusInternalServerError, "could not prepare configuration audit")
		}
		candidate = append(candidate, configAuditPrefix...)
		candidate = append(candidate, line...)
		candidate = append(candidate, '\n')
	}
	if len(candidate) > configEditFileLimit {
		return fiber.NewError(fiber.StatusInsufficientStorage, "restart override audit is full")
	}
	if writeErr := e.write(path, overlay.raw, candidate); writeErr != nil {
		actual, readErr := readConfigEditOverlay(path)
		if readErr != nil || !bytes.Equal(actual.raw, candidate) {
			if readErr == nil && !bytes.Equal(actual.raw, overlay.raw) {
				return fiber.NewError(fiber.StatusConflict, "restart override changed after preview")
			}
			return fiber.NewError(fiber.StatusInternalServerError, "could not save the restart override")
		}
		// The shared writer can report a directory sync error after the atomic rename.
	}
	delete(e.previews, body.PreviewID)
	return c.JSON(fiber.Map{"idempotent": false, "restart_required": true})
}
