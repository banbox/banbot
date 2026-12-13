package live

import (
	"bytes"
	"context"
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
	"github.com/banbox/banbot/web/op"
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

// configEditOps are the dashboard routes of the restart-time configuration override; they carry secrets of
// nobody but are never cached.
func (h *apiHandlers) configEditOps() []op.Op {
	editor := h.configEditor
	return []op.Op{
		accountOp(h, op.Meta{Name: "get_config_edit", Path: "/config_edit", Level: op.Read, Idempotent: true, NoStore: true,
			Summary: "Read the whitelisted restart-time configuration values and the saved override of the account"},
			func(ctx context.Context, account string, _ struct{}) (*configEditView, error) {
				st, err := h.configEditState(ctx, account, false)
				if err != nil {
					return nil, err
				}
				if st.path == "" {
					return &configEditView{Running: st.running, Provenance: settingsConfigOrigins(st.cfg, st.running, nil, false)}, nil
				}
				editor.mu.Lock()
				defer editor.mu.Unlock()
				overlay, err := readConfigEditOverlay(st.path)
				if err != nil {
					return nil, fiber.NewError(fiber.StatusInternalServerError, "could not read the restart override")
				}
				return &configEditView{CanWrite: true, Running: st.running, Saved: overlay.values, Overlay: "@" + filepath.Base(st.path),
					Provenance: settingsConfigOrigins(st.cfg, st.running, overlay.values, true)}, nil
			}),
		accountOp(h, op.Meta{Name: "preview_config_edit", Path: "/config_edit_preview", Method: "POST", Level: op.Trade, NoStore: true,
			Summary: "Preview a restart-time configuration change; the returned preview ID is valid for ten minutes"},
			func(ctx context.Context, account string, in configEditPreviewIn) (*configEditPreviewOut, error) {
				st, err := h.configEditState(ctx, account, true)
				if err != nil {
					return nil, err
				}
				editor.mu.Lock()
				defer editor.mu.Unlock()
				overlay, err := readConfigEditOverlay(st.path)
				if err != nil {
					return nil, fiber.NewError(fiber.StatusInternalServerError, "could not read the restart override")
				}
				return editor.preview(in, st.actor, account, st.running, overlay)
			}),
		accountOp(h, op.Meta{Name: "apply_config_edit", Path: "/config_edit_apply", Method: "POST", Level: op.Trade, NoStore: true, Idempotent: true,
			Summary: "Save a previewed restart-time configuration change; it takes effect after the next restart"},
			func(ctx context.Context, account string, in configEditApplyIn) (*configEditApplyOut, error) {
				st, err := h.configEditState(ctx, account, true)
				if err != nil {
					return nil, err
				}
				editor.mu.Lock()
				defer editor.mu.Unlock()
				overlay, err := readConfigEditOverlay(st.path)
				if err != nil {
					return nil, fiber.NewError(fiber.StatusInternalServerError, "could not read the restart override")
				}
				in.IdempotencyKey = idempotencyKey(ctx, in.IdempotencyKey)
				return editor.apply(in, st.actor, account, st.path, overlay)
			}),
	}
}

// configEditAccess is what a configuration edit request may touch: the running values and, for an
// administrator of a trading account, the override file.
type configEditAccess struct {
	cfg     *config.Config
	running map[string]string
	actor   string
	path    string
}

// configEditState resolves the running values and the override path of an account; a write needs the
// administrator role and an override path.
func (h *apiHandlers) configEditState(ctx context.Context, account string, write bool) (configEditAccess, error) {
	cfg := h.configView()
	if cfg == nil {
		return configEditAccess{}, fiber.NewError(fiber.StatusServiceUnavailable, "runtime configuration is unavailable")
	}
	location, _ := h.displayLocation("")
	running := map[string]string{"display_timezone": "Local", "show_lang_code": "zh-CN"}
	if location != nil && validConfigEditValue("display_timezone", location.String()) {
		running["display_timezone"] = location.String()
	}
	if validConfigEditValue("show_lang_code", cfg.ShowLangCode) {
		running["show_lang_code"] = cfg.ShowLangCode
	}
	p, _ := op.PrincipalFrom(ctx)
	isAdmin := p.User != "" && strings.EqualFold(p.Roles[account], "admin")
	if !isAdmin && write {
		return configEditAccess{}, fiber.NewError(fiber.StatusForbidden, "administrator role required")
	}
	st := configEditAccess{cfg: cfg, running: running, actor: p.User}
	if isAdmin {
		st.path = h.configEditPath(cfg, account)
	}
	if st.path == "" && write {
		return configEditAccess{}, fiber.NewError(fiber.StatusForbidden, "restart override is unavailable for this account")
	}
	return st, nil
}

type configEditView struct {
	CanWrite   bool                            `json:"can_write"`
	Running    map[string]string               `json:"running"`
	Saved      map[string]string               `json:"saved,omitempty"`
	Overlay    string                          `json:"overlay,omitempty"`
	Provenance map[string]settingsConfigOrigin `json:"provenance"`
}

type configEditPreviewIn struct {
	Changes map[string]string `json:"changes" validate:"max=16"`
}

type configEditPreviewOut struct {
	PreviewID       string           `json:"preview_id"`
	Diff            []configEditDiff `json:"diff"`
	RestartRequired bool             `json:"restart_required"`
}

type configEditApplyIn struct {
	PreviewID      string `json:"preview_id" validate:"required"`
	IdempotencyKey string `json:"idempotency_key,omitempty" validate:"max=128"`
}

type configEditApplyOut struct {
	Idempotent      bool `json:"idempotent"`
	RestartRequired bool `json:"restart_required"`
}

func (h *apiHandlers) configEditPath(cfg *config.Config, account string) string {
	if h.deps.Config == nil || h.deps.Config.DataDir() == "" || cfg.APIServer == nil {
		return ""
	}
	if acct := h.deps.AccountConfigs()[account]; acct == nil || acct.NoTrade {
		return ""
	}
	// Only the operator-selected restart command consumes this account's overlay.
	identity, _ := json.Marshal([]any{cfg.Name, cfg.Env, cfg.MarketLabels(), cfg.APIServer.BindIPAddr, cfg.APIServer.Port, account})
	digest := sha256.Sum256(identity)
	dir, err := filepath.Abs(h.deps.Config.DataDir())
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

func (e *configEditor) preview(body configEditPreviewIn, actor, account string, running map[string]string, overlay configEditOverlay) (*configEditPreviewOut, error) {
	diff := make([]configEditDiff, 0, len(running))
	for _, field := range slices.Sorted(maps.Keys(body.Changes)) {
		value := body.Changes[field]
		if !validConfigEditValue(field, value) {
			return nil, fiber.NewError(fiber.StatusBadRequest, "field or value is outside the configuration allowlist")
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
		return nil, fiber.NewError(fiber.StatusBadRequest, "no configuration changes")
	}
	now := time.Now()
	for id, preview := range e.previews {
		if !now.Before(preview.expires) {
			delete(e.previews, id)
		}
	}
	if len(e.previews) >= configPreviewLimit {
		return nil, fiber.NewError(fiber.StatusTooManyRequests, "too many active configuration previews")
	}
	id := rand.Text()
	e.previews[id] = configEditPreview{actor: strings.Clone(actor), account: strings.Clone(account),
		revision: sha256.Sum256(overlay.raw), diff: diff, expires: now.Add(configPreviewTTL)}
	return &configEditPreviewOut{PreviewID: id, Diff: diff, RestartRequired: true}, nil
}

func (e *configEditor) apply(body configEditApplyIn, actor, account, path string, overlay configEditOverlay) (*configEditApplyOut, error) {
	if len(body.PreviewID) != configPreviewIDSize || strings.TrimSpace(body.IdempotencyKey) == "" || len(body.IdempotencyKey) > 128 {
		return nil, fiber.NewError(fiber.StatusBadRequest, "preview and idempotency key required")
	}
	identity, _ := json.Marshal([]string{actor, account, body.IdempotencyKey})
	keyHash := fmt.Sprintf("%x", sha256.Sum256(identity))
	for _, record := range overlay.audit {
		if record.KeyHash == keyHash {
			if record.Preview != body.PreviewID {
				return nil, fiber.NewError(fiber.StatusConflict, "idempotency key was used for a different preview")
			}
			return &configEditApplyOut{Idempotent: true, RestartRequired: true}, nil
		}
	}
	now := time.Now()
	preview, ok := e.previews[body.PreviewID]
	if !ok || preview.actor != actor || preview.account != account || !now.Before(preview.expires) {
		return nil, fiber.NewError(fiber.StatusConflict, "configuration preview expired or unavailable")
	}
	if preview.revision != sha256.Sum256(overlay.raw) {
		return nil, fiber.NewError(fiber.StatusConflict, "restart override changed after preview")
	}
	record := configEditAudit{TimeMS: now.UnixMilli(), Source: "web", Action: "config_edit",
		Actor: actor, Account: account, KeyHash: keyHash, Preview: body.PreviewID}
	for _, change := range preview.diff {
		overlay.values[change.Field] = change.After
		record.Fields = append(record.Fields, change.Field)
	}
	candidate, err := yaml.Marshal(overlay.values)
	if err != nil {
		return nil, fiber.NewError(fiber.StatusInternalServerError, "could not prepare the restart override")
	}
	// Commit the audit and edit together. The startup loader ignores the audit comments.
	for _, item := range append(overlay.audit, record) {
		line, err := json.Marshal(item)
		if err != nil {
			return nil, fiber.NewError(fiber.StatusInternalServerError, "could not prepare configuration audit")
		}
		candidate = append(candidate, configAuditPrefix...)
		candidate = append(candidate, line...)
		candidate = append(candidate, '\n')
	}
	if len(candidate) > configEditFileLimit {
		return nil, fiber.NewError(fiber.StatusInsufficientStorage, "restart override audit is full")
	}
	if writeErr := e.write(path, overlay.raw, candidate); writeErr != nil {
		actual, readErr := readConfigEditOverlay(path)
		if readErr != nil || !bytes.Equal(actual.raw, candidate) {
			if readErr == nil && !bytes.Equal(actual.raw, overlay.raw) {
				return nil, fiber.NewError(fiber.StatusConflict, "restart override changed after preview")
			}
			return nil, fiber.NewError(fiber.StatusInternalServerError, "could not save the restart override")
		}
		// The shared writer can report a directory sync error after the atomic rename.
	}
	delete(e.previews, body.PreviewID)
	return &configEditApplyOut{RestartRequired: true}, nil
}
