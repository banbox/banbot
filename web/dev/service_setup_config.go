package dev

import (
	"errors"
	"maps"
	"math"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/web/workspace/setup"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/gofiber/fiber/v2"
	"gopkg.in/yaml.v3"
)

type setupField struct {
	Key     string   `json:"key"`
	Kind    string   `json:"kind"`
	Group   string   `json:"group"`
	Options []string `json:"options,omitempty"`
	Effect  string   `json:"effect"`
	Value   any      `json:"value,omitempty"`
	Source  string   `json:"source,omitempty"`
	Running any      `json:"running,omitempty"`
}

func setupFields() []setupField {
	return []setupField{
		{Key: "database.url", Kind: "secret", Group: "database", Effect: "restart"},
		{Key: "database.db_type", Kind: "select", Group: "database", Effect: "restart", Options: []string{"", "questdb", "timescale"}},
		{Key: "database.max_pool_size", Kind: "number", Group: "database", Effect: "restart"},
		{Key: "database.auto_create", Kind: "boolean", Group: "database", Effect: "restart"},
		// market.label selects the entry of `markets` the market fields edit (as account.name does for accounts)
		{Key: "market.label", Kind: "text", Group: "market", Effect: "restart"},
		{Key: "market.venue", Kind: "text", Group: "market", Effect: "restart"},
		{Key: "market.type", Kind: "select", Group: "market", Effect: "restart", Options: append([]string{""}, config.MarketTypes...)},
		{Key: "account.name", Kind: "text", Group: "account", Effect: "restart"},
		{Key: "account.venue", Kind: "text", Group: "account", Effect: "restart"},
		{Key: "account.no_trade", Kind: "boolean", Group: "account", Effect: "restart"},
		{Key: "account.api_key", Kind: "secret", Group: "account", Effect: "restart"},
		{Key: "account.api_secret", Kind: "secret", Group: "account", Effect: "restart"},
		{Key: "display_timezone", Kind: "text", Group: "display", Effect: "restart"},
		{Key: "time_start", Kind: "text", Group: "backtest", Effect: "next_run"},
		{Key: "time_end", Kind: "text", Group: "backtest", Effect: "next_run"},
		{Key: "base_currency", Kind: "text", Group: "backtest", Effect: "restart"},
		{Key: "stake_amount", Kind: "number", Group: "backtest", Effect: "next_run"},
		{Key: "bt_strict", Kind: "boolean", Group: "backtest", Effect: "next_run"},
		{Key: "bt_no_kline_download", Kind: "boolean", Group: "backtest", Effect: "next_run"},
	}
}

type setupLayer struct {
	name string
	raw  []byte
	root *yaml.Node
}

type setupDraft struct {
	base, local setupLayer
	overrides   []setupLayer
	path        string
	digest      string
}

func setupLayerAt(name, path string, optional bool) (setupLayer, error) {
	raw, err := setup.ReadFile(path)
	if err != nil && !(optional && os.IsNotExist(err)) {
		return setupLayer{}, errors.New("Unable to read configuration layer")
	}
	root, err := setup.ParseYAML(raw)
	return setupLayer{name: name, raw: raw, root: root}, err
}

func (s *DevServer) loadSetupDraft() (*setupDraft, error) {
	basePath, err := s.setupPath("base")
	if err != nil {
		return nil, err
	}
	localPath, err := s.setupPath("local")
	if err != nil {
		return nil, err
	}
	base, err := setupLayerAt("config.yml", basePath, true)
	if err != nil {
		return nil, err
	}
	local, err := setupLayerAt("config.local.yml", localPath, true)
	if err != nil {
		return nil, err
	}
	draft := &setupDraft{base: base, local: local, path: localPath}
	parts := [][]byte{[]byte(localPath), base.raw, local.raw}
	for _, path := range s.configPaths {
		layer, err := setupLayerAt("--config", path, false)
		if err != nil {
			return nil, err
		}
		draft.overrides = append(draft.overrides, layer)
		parts = append(parts, layer.raw)
	}
	if s.setupArgs != nil && s.setupArgs.ConfigData != "" {
		raw := []byte(s.setupArgs.ConfigData)
		root, err := setup.ParseYAML(raw)
		if err != nil {
			return nil, err
		}
		draft.overrides = append(draft.overrides, setupLayer{name: "--config-data", raw: raw, root: root})
		parts = append(parts, raw)
	}
	draft.digest = setupDigest(parts...)
	return draft, nil
}

func (d *setupDraft) layers() []setupLayer {
	return append([]setupLayer{d.base, d.local}, d.overrides...)
}

func (d *setupDraft) lookup(path ...string) (*yaml.Node, string) {
	layers := d.layers()
	for i := len(layers) - 1; i >= 0; i-- {
		if node := setup.Lookup(layers[i].root, path); node != nil {
			if node.Kind == yaml.AliasNode {
				node = node.Alias
			}
			return node, layers[i].name
		}
	}
	return nil, ""
}

var setupName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

func (d *setupDraft) accounts() []string {
	names := map[string]bool{}
	for _, layer := range d.layers() {
		node := setup.Lookup(layer.root, []string{"accounts"})
		if node != nil && node.Kind == yaml.MappingNode {
			for i := 0; i < len(node.Content); i += 2 {
				if name := node.Content[i].Value; setupName.MatchString(name) {
					names[name] = true
				}
			}
		}
	}
	keys := make([]string, 0, len(names))
	for name := range names {
		keys = append(keys, name)
	}
	slices.Sort(keys)
	return keys
}

// setupMarketLabel is the shape of a `markets` label (config.NormalizeMarkets enforces the same).
var setupMarketLabel = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// markets lists the labels of `markets` over every layer, sorted.
func (d *setupDraft) markets() []string {
	names := map[string]bool{}
	for _, layer := range d.layers() {
		node := setup.Lookup(layer.root, []string{"markets"})
		if node != nil && node.Kind == yaml.MappingNode {
			for i := 0; i < len(node.Content); i += 2 {
				if name := node.Content[i].Value; setupMarketLabel.MatchString(name) {
					names[name] = true
				}
			}
		}
	}
	return slices.Sorted(maps.Keys(names))
}

// marketLabel is the market the structured form edits: the requested label, else the first configured one.
func (d *setupDraft) marketLabel(requested string) string {
	if requested != "" {
		return requested
	}
	if labels := d.markets(); len(labels) > 0 {
		return labels[0]
	}
	return ""
}

// marketDataVenue is the data venue of a market of the draft: `data`, else `venue`.
func (d *setupDraft) marketDataVenue(label string) string {
	if venue := d.expanded("markets", label, "data"); venue != "" {
		return venue
	}
	return d.expanded("markets", label, "venue")
}

// marketRefs describes the markets of the draft for status payloads.
func (d *setupDraft) marketRefs() []core.MarketRef {
	refs := []core.MarketRef{}
	for _, label := range d.markets() {
		venue := d.expanded("markets", label, "venue")
		ref := core.MarketRef{Label: label, Profile: d.expanded("markets", label, "profile"),
			DataVenue: d.marketDataVenue(label), TradeVenue: d.expanded("markets", label, "broker"),
			Type: d.expanded("markets", label, "type")}
		if ref.TradeVenue == "" {
			ref.TradeVenue = venue
		}
		refs = append(refs, ref)
	}
	return refs
}

func setupFieldPath(key, account, market string) []string {
	switch key {
	case "account.name", "market.label":
		return nil
	case "account.no_trade", "account.venue":
		return []string{"accounts", account, strings.TrimPrefix(key, "account.")}
	case "account.api_key", "account.api_secret":
		return []string{"accounts", account, "prod", strings.TrimPrefix(key, "account.")}
	case "market.venue", "market.type":
		return []string{"markets", market, strings.TrimPrefix(key, "market.")}
	default:
		return strings.Split(key, ".")
	}
}

func readSetupValue(field setupField, node *yaml.Node) any {
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag == "!!null" {
		return nil
	}
	if field.Kind == "secret" {
		return setup.SecretValue(node.Value)
	}
	if setup.SensitiveValue(node.Value) {
		return nil
	}
	switch field.Kind {
	case "number":
		var value float64
		if node.Decode(&value) == nil && !math.IsNaN(value) && !math.IsInf(value, 0) {
			return value
		}
	case "boolean":
		var value bool
		if node.Decode(&value) == nil {
			return value
		}
	default:
		return node.Value
	}
	return nil
}

func (s *DevServer) setupResponse(draft *setupDraft, account, market string) fiber.Map {
	accounts := draft.accounts()
	if account == "" {
		account = "default"
		if len(accounts) > 0 && !slices.Contains(accounts, account) {
			account = accounts[0]
		}
	}
	markets := draft.markets()
	market = draft.marketLabel(market)
	var running *config.Config
	if !s.setupOnly && s.Data != nil && s.Data.Config != nil {
		running = s.Data.Config.View()
	}
	fields := append(setupFields(), draft.starterFields()...)
	for i := range fields {
		field := &fields[i]
		if field.Key == "account.name" {
			field.Value, field.Options = account, accounts
			continue
		}
		if field.Key == "market.label" {
			field.Value, field.Options = market, markets
			continue
		}
		path := setupFieldPath(field.Key, account, market)
		if field.Group == "market" && market == "" {
			continue
		}
		node, source := draft.lookup(path...)
		field.Value, field.Source = readSetupValue(*field, node), source
		if field.Key == "account.no_trade" && !slices.Contains(accounts, account) && field.Value == nil {
			field.Value = true
		}
		if field.Key == "display_timezone" && s.setupArgs != nil && s.setupArgs.TimeZone != "" {
			field.Source, field.Value = "--tz", s.setupArgs.TimeZone
		}
		field.Running = runningSetupValue(running, field.Key, account, market)
	}
	return fiber.Map{"fields": fields, "digest": draft.digest, "setup_only": s.setupOnly}
}

func runningSetupValue(cfg *config.Config, key, account, market string) any {
	if cfg == nil {
		return nil
	}
	switch key {
	case "database.url", "database.db_type", "database.max_pool_size", "database.auto_create":
		if cfg.Database == nil {
			return nil
		}
		return map[string]any{
			"database.url": setup.SecretValue(cfg.Database.Url), "database.db_type": cfg.Database.DbType,
			"database.max_pool_size": cfg.Database.MaxPoolSize, "database.auto_create": cfg.Database.AutoCreate,
		}[key]
	case "market.venue":
		if item := cfg.Markets[market]; item != nil {
			return item.Venue
		}
	case "market.type":
		if item := cfg.Markets[market]; item != nil {
			return item.Type
		}
	case "display_timezone":
		return cfg.DisplayTimezone
	case "time_start":
		return cfg.TimeStart
	case "time_end":
		return cfg.TimeEnd
	case "stake_amount":
		return cfg.StakeAmount
	case "base_currency":
		return cfg.BaseCurrency
	case "bt_strict":
		return cfg.BTStrict
	case "bt_no_kline_download":
		return cfg.BTNoKlineDownload
	case "account.no_trade":
		if item := cfg.Accounts[account]; item != nil {
			return item.NoTrade
		}
	case "account.venue":
		if item := cfg.Accounts[account]; item != nil {
			return item.Venue
		}
	}
	return nil
}

type setupChangeRequest struct {
	Digest  string         `json:"digest"`
	Changes map[string]any `json:"changes"`
	Target  string         `json:"target"`
}

func validateSetupField(field setupField, value any) bool {
	switch field.Kind {
	case "boolean":
		_, ok := value.(bool)
		return ok
	case "number":
		num, ok := value.(float64)
		if !ok || num < 0 || math.IsInf(num, 0) || math.IsNaN(num) {
			return false
		}
		return field.Key != "database.max_pool_size" || num == math.Trunc(num) && num <= math.MaxInt32
	case "text", "select", "secret":
		text, ok := value.(string)
		if !ok || len(text) > 4096 || strings.ContainsAny(text, "\x00\r\n") || text == setup.Mask {
			return false
		}
		if field.Kind == "select" {
			return slices.Contains(field.Options, text)
		}
		switch field.Key {
		case "account.name", "market.venue":
			return setupName.MatchString(text)
		case "account.venue":
			return text == "" || setupName.MatchString(text)
		case "market.label":
			return setupMarketLabel.MatchString(text)
		case "display_timezone":
			if text != "" {
				_, err := time.LoadLocation(text)
				return err == nil
			}
		case "time_start", "time_end":
			if text != "" {
				_, err := btime.ParseTimeMSInLocation(text, time.UTC)
				return err == nil
			}
		case "base_currency":
			return len(setupCurrencies(text)) == 1
		case "database.url":
			if text != "" && !setup.EnvRef.MatchString(text) {
				_, ok := parseSetupDBURL(text)
				return ok
			}
		}
		return true
	}
	return false
}

// applySetupChanges writes the form changes into the local layer. It returns the account and the market label the
// form edits.
func applySetupChanges(draft *setupDraft, changes map[string]any) (string, string, map[string]string) {
	errorsByKey := map[string]string{}
	account, _ := changes["account.name"].(string)
	market, _ := changes["market.label"].(string)
	var accountChanged, marketChanged bool
	fields := setupFields()
	starter := draft.starterFields()
	for _, field := range starter {
		if value, found := changes[field.Key]; found && !validateSetupField(field, value) {
			errorsByKey[field.Key] = "invalid"
		}
	}
	for _, field := range fields {
		if value, found := changes[field.Key]; found {
			if !validateSetupField(field, value) {
				errorsByKey[field.Key] = "invalid"
			}
			accountChanged = accountChanged || field.Group == "account"
			marketChanged = marketChanged || (field.Group == "market" && field.Key != "market.label")
		}
	}
	if accountChanged && account == "" {
		errorsByKey["account.name"] = "required"
	}
	if marketChanged && market == "" {
		// a form that edits the only configured market need not name it
		if market = draft.marketLabel(""); market == "" || len(draft.markets()) > 1 {
			market = ""
			errorsByKey["market.label"] = "required"
		}
	}
	if len(errorsByKey) > 0 {
		return account, market, errorsByKey
	}
	used := 0
	priorAccounts := draft.accounts()
	for _, field := range fields {
		value, found := changes[field.Key]
		if !found {
			continue
		}
		used++
		path := setupFieldPath(field.Key, account, market)
		if len(path) == 0 {
			continue
		}
		_, source := draft.lookup(path...)
		if strings.HasPrefix(source, "--") {
			errorsByKey[field.Key] = "conflict"
			continue
		}
		if err := setup.SetValue(draft.local.root, path, value); err != nil {
			errorsByKey[field.Key] = "invalid"
		}
	}
	used += draft.applyStarter(starter, changes, errorsByKey)
	if used != len(changes) {
		errorsByKey["_form"] = "invalid"
	}
	if accountChanged && !slices.Contains(priorAccounts, account) {
		if _, set := changes["account.no_trade"]; !set {
			if err := setup.SetValue(draft.local.root, []string{"accounts", account, "no_trade"}, true); err != nil {
				errorsByKey["account.name"] = "invalid"
			}
		}
	}
	return account, market, errorsByKey
}

func parseSetupDBURL(value string) (*url.URL, bool) {
	u, err := url.Parse(value)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Hostname() == "" ||
		u.Fragment != "" || strings.ContainsAny(u.Hostname(), ",/ \\;\r\n\t") {
		return nil, false
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, false
	}
	for key, values := range query {
		if len(values) != 1 || (key != "sslmode" && key != "connect_timeout") {
			return nil, false
		}
	}
	return u, true
}

func setupError(c *fiber.Ctx, status int, msg string, fields map[string]string) error {
	return c.Status(status).JSON(fiber.Map{"msg": msg, "fields_errors": fields})
}

// setupFail is a failed setup operation: REST renders it as the {msg, fields_errors}
// body with status, MCP maps status to a tool error code.
type setupFail struct {
	status int
	msg    string
	fields map[string]string
}

func (f *setupFail) Error() string { return f.msg }

func newSetupFail(status int, msg string, fields map[string]string) error {
	return &setupFail{status: status, msg: msg, fields: fields}
}

// setupReply renders err for REST: setupFail keeps its status and field errors.
func setupReply(c *fiber.Ctx, err error) error {
	var fail *setupFail
	if errors.As(err, &fail) {
		return setupError(c, fail.status, fail.msg, fail.fields)
	}
	return setupError(c, 500, "Unable to save configuration", nil)
}

// setupToolFail maps a setup failure to the tool error the old status mapping produced.
func setupToolFail(err error) error {
	var fail *setupFail
	if !errors.As(err, &fail) {
		return err
	}
	return statusToolError(fail.status, fail.msg)
}

func setupSameOrigin(c *fiber.Ctx) error {
	c.Set("Cache-Control", "no-store")
	if !sameOriginDevRequest(c) {
		return setupError(c, 403, "Origin is outside this development workspace", nil)
	}
	return c.Next()
}

func (s *DevServer) regSetupConfigAPI(api fiber.Router) {
	setup := api.Group("/setup", setupSameOrigin)
	setup.Get("/mode", func(c *fiber.Ctx) error {
		return c.JSON(fiber.Map{"setup_only": s.setupOnly})
	})
	setup.Get("/config", s.getSetupConfig)
	setup.Post("/config", s.postSetupConfig)
	setup.Post("/test", s.postSetupTest)
	setup.Get("/yaml", s.getSetupYAML)
	setup.Post("/yaml", s.postSetupYAML)
}

func (s *DevServer) getSetupConfig(c *fiber.Ctx) error {
	out, err := s.getSetupConfigCore(c.Query("account"), c.Query("market"))
	if err != nil {
		return setupReply(c, err)
	}
	return c.JSON(out)
}

func (s *DevServer) getSetupConfigCore(account, market string) (any, error) {
	if account != "" && !setupName.MatchString(account) {
		return nil, newSetupFail(400, "Invalid account name", map[string]string{"account.name": "invalid"})
	}
	draft, err := s.loadSetupDraft()
	if err != nil {
		return nil, newSetupFail(400, err.Error(), nil)
	}
	if market != "" && !setupMarketLabel.MatchString(market) {
		return nil, newSetupFail(400, "Invalid market label", map[string]string{"market.label": "invalid"})
	}
	return s.setupResponse(draft, account, market), nil
}

func readSetupChange(c *fiber.Ctx) (setupChangeRequest, bool) {
	var request setupChangeRequest
	ok := len(c.Body()) <= setup.FileLimit && c.Is("json") && c.BodyParser(&request) == nil
	return request, ok
}

func (s *DevServer) setupCandidate(request setupChangeRequest) (*setupDraft, [2]string, error) {
	draft, err := s.loadSetupDraft()
	if err != nil {
		return nil, [2]string{}, newSetupFail(400, err.Error(), nil)
	}
	if request.Digest == "" || request.Digest != draft.digest {
		return nil, [2]string{}, newSetupFail(409, "Configuration changed. Reload it before saving.", nil)
	}
	account, market, invalid := applySetupChanges(draft, request.Changes)
	if _, changed := request.Changes["display_timezone"]; changed && s.setupArgs != nil && s.setupArgs.TimeZone != "" {
		invalid["display_timezone"] = "conflict"
	}
	if len(invalid) != 0 {
		return nil, [2]string{}, newSetupFail(400, "Check the identified fields", invalid)
	}
	return draft, [2]string{account, market}, nil
}

func (s *DevServer) postSetupConfig(c *fiber.Ctx) error {
	request, ok := readSetupChange(c)
	if !ok {
		return setupError(c, 400, "Invalid configuration request", nil)
	}
	draft, selected, err := s.setupCandidate(request)
	if err != nil {
		return setupReply(c, err)
	}
	if len(request.Changes) > 0 {
		candidate, err := yaml.Marshal(draft.local.root)
		if err != nil || len(candidate) > setup.FileLimit {
			return setupError(c, 400, "Invalid configuration YAML", nil)
		}
		if err = setup.SaveFile(draft.path, draft.local.raw, candidate); err != nil {
			return setupReply(c, setupWriteFail(err))
		}
		draft, err = s.loadSetupDraft()
		if err != nil {
			return setupError(c, 400, err.Error(), nil)
		}
	}
	return c.JSON(s.setupResponse(draft, selected[0], selected[1]))
}

func (s *DevServer) getSetupYAML(c *fiber.Ctx) error {
	out, err := s.getSetupYAMLCore(c.Query("file"))
	if err != nil {
		return setupReply(c, err)
	}
	return c.JSON(out)
}

// setupYAMLOut is the masked content of one setup YAML file and its edit digest.
type setupYAMLOut struct {
	Data   string `json:"data"`
	Digest string `json:"digest"`
}

func (s *DevServer) getSetupYAMLCore(file string) (setupYAMLOut, error) {
	path, err := s.setupPath(file)
	if err != nil {
		return setupYAMLOut{}, newSetupFail(400, err.Error(), nil)
	}
	layer, err := setupLayerAt("", path, true)
	if err != nil || setup.ProjectYAML(layer.root, "") != nil {
		return setupYAMLOut{}, newSetupFail(400, "Unable to display this YAML safely", nil)
	}
	var content []byte
	if len(layer.raw) != 0 {
		content, err = yaml.Marshal(layer.root)
		if err != nil {
			return setupYAMLOut{}, newSetupFail(400, "Unable to display this YAML safely", nil)
		}
	}
	return setupYAMLOut{Data: string(content), Digest: setupDigest([]byte(path), layer.raw)}, nil
}

// setupYAMLUpdate is a validated replacement of one setup YAML file.
type setupYAMLUpdate struct {
	path string
	raw  []byte
	out  []byte
}

// prepareSetupYAML validates a masked YAML edit against the stored file and
// returns the bytes to write. It never writes, so previews share this path.
func (s *DevServer) prepareSetupYAML(file, content, digest string) (*setupYAMLUpdate, int, string) {
	path, err := s.setupPath(file)
	if err != nil {
		return nil, 400, err.Error()
	}
	layer, err := setupLayerAt("", path, true)
	if err != nil {
		return nil, 400, err.Error()
	}
	if digest != setupDigest([]byte(path), layer.raw) {
		return nil, 409, "Configuration changed. Reload it before saving."
	}
	candidate, err := setup.ParseYAML([]byte(content))
	if err != nil {
		return nil, 400, err.Error()
	}
	projected, _ := setup.ParseYAML(layer.raw)
	if err := setup.ProjectYAML(projected, ""); err != nil || setup.RestoreYAML(candidate, layer.root, projected) != nil {
		return nil, 400, "Unable to preserve masked values at their original positions"
	}
	out, err := yaml.Marshal(candidate)
	if err != nil || len(out) > setup.FileLimit {
		return nil, 400, "Invalid configuration YAML"
	}
	return &setupYAMLUpdate{path: path, raw: layer.raw, out: out}, 0, ""
}

type setupYAMLSaveIn struct {
	File    string `json:"file"`
	Content string `json:"content"`
	Digest  string `json:"digest"`
}

func (s *DevServer) postSetupYAML(c *fiber.Ctx) error {
	var request setupYAMLSaveIn
	if len(c.Body()) > setup.FileLimit || !c.Is("json") || c.BodyParser(&request) != nil {
		return setupError(c, 400, "Invalid configuration request", nil)
	}
	out, err := s.postSetupYAMLCore(request)
	if err != nil {
		return setupReply(c, err)
	}
	return c.JSON(out)
}

func (s *DevServer) postSetupYAMLCore(request setupYAMLSaveIn) (fiber.Map, error) {
	update, status, msg := s.prepareSetupYAML(request.File, request.Content, request.Digest)
	if update == nil {
		return nil, newSetupFail(status, msg, nil)
	}
	if err := setup.SaveFile(update.path, update.raw, update.out); err != nil {
		return nil, setupWriteFail(err)
	}
	return fiber.Map{"digest": setupDigest([]byte(update.path), update.out)}, nil
}

func setupWriteFail(err error) error {
	if errors.Is(err, setup.ErrChanged) {
		return newSetupFail(409, err.Error(), nil)
	}
	return newSetupFail(500, "Unable to save configuration", nil)
}
