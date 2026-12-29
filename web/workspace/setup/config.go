package setup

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

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/web/workspace/fail"
	"gopkg.in/yaml.v3"
)

type Field struct {
	Key     string   `json:"key"`
	Kind    string   `json:"kind"`
	Group   string   `json:"group"`
	Options []string `json:"options,omitempty"`
	Effect  string   `json:"effect"`
	Value   any      `json:"value,omitempty"`
	Source  string   `json:"source,omitempty"`
	Running any      `json:"running,omitempty"`
}

// formSchemaPaths maps a form field to the configuration key it edits; the kind and the select options of the
// field are declared by that key's struct tags (see TestFormFieldsMatchSchema).
func formSchemaPaths() map[string]string {
	return map[string]string{
		"database.url": "database.url", "database.db_type": "database.db_type", "database.max_pool_size": "database.max_pool_size",
		"database.auto_create": "database.auto_create", "market.venue": "markets.<label>.venue", "market.type": "markets.<label>.type",
		"account.venue": "accounts.<name>.venue", "account.no_trade": "accounts.<name>.no_trade",
		"account.api_key": "accounts.<name>.prod.api_key", "account.api_secret": "accounts.<name>.prod.api_secret",
		"display_timezone": "display_timezone", "time_start": "time_start", "time_end": "time_end", "base_currency": "base_currency",
		"stake_amount": "stake_amount", "bt_strict": "bt_strict", "bt_no_kline_download": "bt_no_kline_download",
	}
}

// selectOptions lists the choices of a select field from its declared enum, led by the empty "unset" choice.
func selectOptions(key string) []string {
	decl, _ := config.LookupField(formSchemaPaths()[key])
	return append([]string{""}, decl.Enum...)
}

func formFields() []Field {
	return []Field{
		{Key: "database.url", Kind: "secret", Group: "database", Effect: "restart"},
		{Key: "database.db_type", Kind: "select", Group: "database", Effect: "restart", Options: selectOptions("database.db_type")},
		{Key: "database.max_pool_size", Kind: "number", Group: "database", Effect: "restart"},
		{Key: "database.auto_create", Kind: "boolean", Group: "database", Effect: "restart"},
		// market.label selects the entry of `markets` the market fields edit (as account.name does for accounts)
		{Key: "market.label", Kind: "text", Group: "market", Effect: "restart"},
		{Key: "market.venue", Kind: "text", Group: "market", Effect: "restart"},
		{Key: "market.type", Kind: "select", Group: "market", Effect: "restart", Options: selectOptions("market.type")},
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

type layer struct {
	name string
	raw  []byte
	root *yaml.Node
}

type Draft struct {
	base, local layer
	overrides   []layer
	path        string
	digest      string
}

func layerAt(name, path string, optional bool) (layer, error) {
	raw, err := ReadFile(path)
	if err != nil && !(optional && os.IsNotExist(err)) {
		return layer{}, errors.New("Unable to read configuration layer")
	}
	root, err := ParseYAML(raw)
	return layer{name: name, raw: raw, root: root}, err
}

// LoadDraft reads the layers of the configuration (files, --config files, --config-data) and their digest.
func (s *Service) LoadDraft() (*Draft, error) {
	basePath, err := s.path("base")
	if err != nil {
		return nil, err
	}
	localPath, err := s.path("local")
	if err != nil {
		return nil, err
	}
	base, err := layerAt("config.yml", basePath, true)
	if err != nil {
		return nil, err
	}
	local, err := layerAt("config.local.yml", localPath, true)
	if err != nil {
		return nil, err
	}
	draft := &Draft{base: base, local: local, path: localPath}
	parts := [][]byte{[]byte(localPath), base.raw, local.raw}
	for _, path := range s.ConfigPaths {
		layer, err := layerAt("--config", path, false)
		if err != nil {
			return nil, err
		}
		draft.overrides = append(draft.overrides, layer)
		parts = append(parts, layer.raw)
	}
	if s.Args != nil && s.Args.ConfigData != "" {
		raw := []byte(s.Args.ConfigData)
		root, err := ParseYAML(raw)
		if err != nil {
			return nil, err
		}
		draft.overrides = append(draft.overrides, layer{name: "--config-data", raw: raw, root: root})
		parts = append(parts, raw)
	}
	draft.digest = Digest(parts...)
	return draft, nil
}

// loadError is why the layers of d, with base and local replaced, would not load as a runtime configuration.
func (s *Service) loadError(d *Draft, base, local []byte, lowest ...[]byte) error {
	var layers []layer
	for _, raw := range lowest {
		layers = append(layers, layer{name: "setup-essentials.yml", raw: raw})
	}
	layers = append(layers, layer{name: "config.yml", raw: base}, layer{name: "config.local.yml", raw: local})
	layers = append(layers, d.overrides...)
	raws, names := make([][]byte, 0, len(layers)), make([]string, 0, len(layers))
	for _, l := range layers {
		if len(l.raw) != 0 {
			raws, names = append(raws, l.raw), append(names, l.name)
		}
	}
	raw, err := config.ParseRaw(raws, names, config.EnvExpandAll())
	if err == nil {
		var spec *config.Spec
		if spec, err = raw.Spec(); err == nil {
			_, err = spec.ForRuntime()
		}
	}
	if err != nil {
		return errors.New(err.Short())
	}
	return nil
}

// checkLoads refuses an edit that turns a loadable configuration into one the next start rejects. An
// incomplete configuration (first setup) may be saved step by step: it is judged with the missing essentials
// filled in, so only a value the loader rejects is refused, never a section that is not written yet.
func (s *Service) checkLoads(d *Draft, base, local []byte) error {
	err := s.loadError(d, base, local)
	if err == nil {
		return nil
	}
	if s.loadError(d, d.base.raw, d.local.raw) != nil {
		if s.loadError(d, d.base.raw, d.local.raw, essentials(d, d.base.raw, d.local.raw)) != nil {
			// already broken for another reason: let the user edit it into shape
			return nil
		}
		if err = s.loadError(d, base, local, essentials(d, base, local)); err == nil {
			return nil
		}
	}
	// the UI drops messages of setup requests; details.reason carries the loader's (secret-scrubbed) cause
	return fail.WithFields(400, "The edited configuration does not load", map[string]string{"reason": err.Error()})
}

// essentials is a lowest layer with the keys the loader requires and base, local and the overrides do not set
// yet: a market (and the venue and type of each declared one), the base currency and a start time.
func essentials(d *Draft, base, local []byte) []byte {
	present := map[string]any{}
	markets := map[string]any{}
	raws := [][]byte{base, local}
	for _, l := range d.overrides {
		raws = append(raws, l.raw)
	}
	for _, raw := range raws {
		var values map[string]any
		if yaml.Unmarshal(raw, &values) != nil {
			continue
		}
		for key, value := range values {
			present[key] = value
		}
		if declared, ok := values["markets"].(map[string]any); ok {
			for label := range declared {
				markets[label] = map[string]any{"venue": "binance", "type": "linear"}
			}
		}
	}
	if len(markets) == 0 {
		markets["crypto"] = map[string]any{"venue": "binance", "type": "linear"}
	}
	fill := map[string]any{"markets": markets}
	if _, ok := present["base_currency"]; !ok {
		fill["base_currency"] = "USDT"
	}
	_, start := present["time_start"]
	_, span := present["timerange"]
	if !start && !span {
		fill["time_start"] = "20200101"
	}
	out, _ := yaml.Marshal(fill)
	return out
}

func (d *Draft) layers() []layer {
	return append([]layer{d.base, d.local}, d.overrides...)
}

func (d *Draft) lookup(path ...string) (*yaml.Node, string) {
	layers := d.layers()
	for i := len(layers) - 1; i >= 0; i-- {
		if node := Lookup(layers[i].root, path); node != nil {
			if node.Kind == yaml.AliasNode {
				node = node.Alias
			}
			return node, layers[i].name
		}
	}
	return nil, ""
}

var namePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

func (d *Draft) accounts() []string {
	names := map[string]bool{}
	for _, layer := range d.layers() {
		node := Lookup(layer.root, []string{"accounts"})
		if node != nil && node.Kind == yaml.MappingNode {
			for i := 0; i < len(node.Content); i += 2 {
				if name := node.Content[i].Value; namePattern.MatchString(name) {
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

// marketLabelPattern is the shape of a `markets` label (config.NormalizeMarkets enforces the same).
var marketLabelPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// markets lists the labels of `markets` over every layer, sorted.
func (d *Draft) markets() []string {
	names := map[string]bool{}
	for _, layer := range d.layers() {
		node := Lookup(layer.root, []string{"markets"})
		if node != nil && node.Kind == yaml.MappingNode {
			for i := 0; i < len(node.Content); i += 2 {
				if name := node.Content[i].Value; marketLabelPattern.MatchString(name) {
					names[name] = true
				}
			}
		}
	}
	return slices.Sorted(maps.Keys(names))
}

// marketLabel is the market the structured form edits: the requested label, else the first configured one.
func (d *Draft) marketLabel(requested string) string {
	if requested != "" {
		return requested
	}
	if labels := d.markets(); len(labels) > 0 {
		return labels[0]
	}
	return ""
}

// marketDataVenue is the data venue of a market of the draft: `data`, else `venue`.
func (d *Draft) marketDataVenue(label string) string {
	if venue := d.expanded("markets", label, "data"); venue != "" {
		return venue
	}
	return d.expanded("markets", label, "venue")
}

// marketRefs describes the markets of the draft for status payloads.
func (d *Draft) marketRefs() []core.MarketRef {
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

func fieldPath(key, account, market string) []string {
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

func readValue(field Field, node *yaml.Node) any {
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag == "!!null" {
		return nil
	}
	if field.Kind == "secret" {
		return SecretValue(node.Value)
	}
	if SensitiveValue(node.Value) {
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

func (s *Service) response(draft *Draft, account, market string) *ConfigOut {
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
	if !s.SetupOnly && s.Running != nil {
		running = s.Running()
	}
	fields := append(formFields(), draft.starterFields()...)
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
		path := fieldPath(field.Key, account, market)
		if field.Group == "market" && market == "" {
			continue
		}
		node, source := draft.lookup(path...)
		field.Value, field.Source = readValue(*field, node), source
		if field.Key == "account.no_trade" && !slices.Contains(accounts, account) && field.Value == nil {
			field.Value = true
		}
		if field.Key == "display_timezone" && s.Args != nil && s.Args.TimeZone != "" {
			field.Source, field.Value = "--tz", s.Args.TimeZone
		}
		field.Running = runningValue(running, field.Key, account, market)
	}
	return &ConfigOut{Fields: fields, Digest: draft.digest, SetupOnly: s.SetupOnly, SetupReason: s.SetupReason}
}

func runningValue(cfg *config.Config, key, account, market string) any {
	if cfg == nil {
		return nil
	}
	switch key {
	case "database.url", "database.db_type", "database.max_pool_size", "database.auto_create":
		if cfg.Database == nil {
			return nil
		}
		return map[string]any{
			"database.url": SecretValue(cfg.Database.Url), "database.db_type": cfg.Database.DbType,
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

type ChangeRequest struct {
	Digest  string         `json:"digest" validate:"required,max=128"`
	Changes map[string]any `json:"changes" validate:"max=64"`
	Target  string         `json:"target,omitempty" validate:"omitempty,oneof=database market" jsonschema:"database or market; only for connection checks"`
}

func validateField(field Field, value any) bool {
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
		if !ok || len(text) > 4096 || strings.ContainsAny(text, "\x00\r\n") || text == Mask {
			return false
		}
		if field.Kind == "select" {
			return slices.Contains(field.Options, text)
		}
		switch field.Key {
		case "account.name", "market.venue":
			return namePattern.MatchString(text)
		case "account.venue":
			return text == "" || namePattern.MatchString(text)
		case "market.label":
			return marketLabelPattern.MatchString(text)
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
			return len(currencies(text)) == 1
		case "database.url":
			if text != "" && !EnvRef.MatchString(text) {
				_, ok := parseDBURL(text)
				return ok
			}
		}
		return true
	}
	return false
}

// applyChanges writes the form changes into the local layer. It returns the account and the market label the
// form edits.
func applyChanges(draft *Draft, changes map[string]any) (string, string, map[string]string) {
	errorsByKey := map[string]string{}
	account, _ := changes["account.name"].(string)
	market, _ := changes["market.label"].(string)
	var accountChanged, marketChanged bool
	fields := formFields()
	starter := draft.starterFields()
	for _, field := range starter {
		if value, found := changes[field.Key]; found && !validateField(field, value) {
			errorsByKey[field.Key] = "invalid"
		}
	}
	for _, field := range fields {
		if value, found := changes[field.Key]; found {
			if !validateField(field, value) {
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
		path := fieldPath(field.Key, account, market)
		if len(path) == 0 {
			continue
		}
		_, source := draft.lookup(path...)
		if strings.HasPrefix(source, "--") {
			errorsByKey[field.Key] = "conflict"
			continue
		}
		if err := SetValue(draft.local.root, path, value); err != nil {
			errorsByKey[field.Key] = "invalid"
		}
	}
	used += draft.applyStarter(starter, changes, errorsByKey)
	if used != len(changes) {
		errorsByKey["_form"] = "invalid"
	}
	if accountChanged && !slices.Contains(priorAccounts, account) {
		if _, set := changes["account.no_trade"]; !set {
			if err := SetValue(draft.local.root, []string{"accounts", account, "no_trade"}, true); err != nil {
				errorsByKey["account.name"] = "invalid"
			}
		}
	}
	return account, market, errorsByKey
}

func parseDBURL(value string) (*url.URL, bool) {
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

// Deps are the process facts the setup service reads.
type Deps struct {
	// DataDir is the workspace data directory holding config.yml and config.local.yml.
	DataDir func() string
	// ConfigPaths are the --config override files, layered over the two files.
	ConfigPaths []string
	// Args carries the --config-data and --tz overrides; nil when none was given.
	Args *config.LoadOptions
	// SetupOnly marks a server started without a usable configuration.
	SetupOnly bool
	// SetupReason says why it could not start fully (setup-only servers).
	SetupReason string
	// Storage is the running database; nil when none is open (setup-only servers).
	Storage *storage.Storage
	// PubDBPath is the path of the shared task database.
	PubDBPath func() string
	// SQLite returns the registry owning the SQLite pools.
	SQLite func() *sqlitex.Registry
	// Running returns the running configuration; nil or a nil result when none is loaded.
	Running func() *config.Config
}

// Service reads, validates, probes and saves the workspace configuration files.
type Service struct{ Deps }

// New returns the setup service over deps.
func New(deps Deps) *Service { return &Service{Deps: deps} }

// ConfigOut is the structured form: every field with its stored and running value, and the edit digest.
type ConfigOut struct {
	Fields    []Field `json:"fields"`
	Digest    string  `json:"digest"`
	SetupOnly bool    `json:"setup_only"`
	// SetupReason says why a setup-only server could not start fully.
	SetupReason string `json:"setup_reason,omitempty"`
}

// Mode reports whether the server runs in setup-only mode.
func (s *Service) Mode() bool { return s.SetupOnly }

// Config returns the form of the account and market (empty for the defaults).
func (s *Service) Config(account, market string) (*ConfigOut, error) {
	if account != "" && !namePattern.MatchString(account) {
		return nil, fail.WithFields(400, "Invalid account name", map[string]string{"account.name": "invalid"})
	}
	draft, err := s.LoadDraft()
	if err != nil {
		return nil, fail.New(400, err.Error())
	}
	if market != "" && !marketLabelPattern.MatchString(market) {
		return nil, fail.WithFields(400, "Invalid market label", map[string]string{"market.label": "invalid"})
	}
	return s.response(draft, account, market), nil
}

func (s *Service) candidate(request ChangeRequest) (*Draft, [2]string, error) {
	draft, err := s.LoadDraft()
	if err != nil {
		return nil, [2]string{}, fail.New(400, err.Error())
	}
	if request.Digest == "" || request.Digest != draft.digest {
		return nil, [2]string{}, fail.New(409, ErrChanged.Error())
	}
	account, market, invalid := applyChanges(draft, request.Changes)
	if _, changed := request.Changes["display_timezone"]; changed && s.Args != nil && s.Args.TimeZone != "" {
		invalid["display_timezone"] = "conflict"
	}
	if len(invalid) != 0 {
		return nil, [2]string{}, fail.WithFields(400, "Check the identified fields", invalid)
	}
	return draft, [2]string{account, market}, nil
}

// SaveConfig applies the form changes to the local layer, saves it and returns the refreshed form.
func (s *Service) SaveConfig(request ChangeRequest) (*ConfigOut, error) {
	draft, selected, err := s.candidate(request)
	if err != nil {
		return nil, err
	}
	if len(request.Changes) > 0 {
		candidate, err := yaml.Marshal(draft.local.root)
		if err != nil || len(candidate) > FileLimit {
			return nil, fail.New(400, "Invalid configuration YAML")
		}
		if err = s.checkLoads(draft, draft.base.raw, candidate); err != nil {
			return nil, err
		}
		if err = SaveFile(draft.path, draft.local.raw, candidate); err != nil {
			return nil, writeFail(err)
		}
		if draft, err = s.LoadDraft(); err != nil {
			return nil, fail.New(400, err.Error())
		}
	}
	return s.response(draft, selected[0], selected[1]), nil
}

// YAMLOut is the masked content of one setup YAML file and its edit digest.
type YAMLOut struct {
	Data   string `json:"data"`
	Digest string `json:"digest"`
}

// YAML returns the masked content of file ("base" or "local").
func (s *Service) YAML(file string) (YAMLOut, error) {
	path, err := s.path(file)
	if err != nil {
		return YAMLOut{}, fail.New(400, err.Error())
	}
	layer, err := layerAt("", path, true)
	if err != nil || ProjectYAML(layer.root, "") != nil {
		return YAMLOut{}, fail.New(400, "Unable to display this YAML safely")
	}
	var content []byte
	if len(layer.raw) != 0 {
		content, err = yaml.Marshal(layer.root)
		if err != nil {
			return YAMLOut{}, fail.New(400, "Unable to display this YAML safely")
		}
	}
	return YAMLOut{Data: string(content), Digest: Digest([]byte(path), layer.raw)}, nil
}

// yamlUpdate is a validated replacement of one setup YAML file.
type yamlUpdate struct {
	path string
	raw  []byte
	out  []byte
}

// prepareYAML validates a masked YAML edit against the stored file and returns the bytes to write.
// It never writes, so previews share this path.
func (s *Service) prepareYAML(file, content, digest string) (*yamlUpdate, error) {
	path, err := s.path(file)
	if err != nil {
		return nil, fail.New(400, err.Error())
	}
	layer, err := layerAt("", path, true)
	if err != nil {
		return nil, fail.New(400, err.Error())
	}
	if digest != Digest([]byte(path), layer.raw) {
		return nil, fail.New(409, ErrChanged.Error())
	}
	candidate, err := ParseYAML([]byte(content))
	if err != nil {
		return nil, fail.New(400, err.Error())
	}
	projected, _ := ParseYAML(layer.raw)
	if err := ProjectYAML(projected, ""); err != nil || RestoreYAML(candidate, layer.root, projected) != nil {
		return nil, fail.New(400, "Unable to preserve masked values at their original positions")
	}
	out, err := yaml.Marshal(candidate)
	if err != nil || len(out) > FileLimit {
		return nil, fail.New(400, "Invalid configuration YAML")
	}
	draft, err := s.LoadDraft()
	if err != nil {
		return nil, fail.New(400, err.Error())
	}
	base, local := draft.base.raw, out
	if file == "base" {
		base, local = out, draft.local.raw
	}
	if err := s.checkLoads(draft, base, local); err != nil {
		return nil, err
	}
	return &yamlUpdate{path: path, raw: layer.raw, out: out}, nil
}

// PreviewOut is the result of validating a YAML edit without saving it.
type PreviewOut struct {
	Valid   bool   `json:"valid"`
	Changed bool   `json:"changed"`
	Diff    string `json:"diff"`
	Digest  string `json:"digest"`
	Note    string `json:"note"`
}

// PreviewYAML validates an edit and returns a line diff of at most diffLines against the stored file.
func (s *Service) PreviewYAML(file, content, digest string, diffLines int) (PreviewOut, error) {
	current, err := s.YAML(file)
	if err != nil {
		return PreviewOut{}, err
	}
	if _, err := s.prepareYAML(file, content, digest); err != nil {
		return PreviewOut{}, err
	}
	diff, changed := LineDiff(current.Data, content, diffLines)
	return PreviewOut{Valid: true, Changed: changed, Diff: diff, Digest: digest,
		Note: "most settings take effect after restart; secrets stay masked"}, nil
}

// SaveYAMLIn is a replacement of one setup YAML file.
type SaveYAMLIn struct {
	File    string `json:"file" validate:"required,oneof=base local" jsonschema:"base (config.yml) or local (config.local.yml)"`
	Content string `json:"content" validate:"max=1048576" jsonschema:"Complete replacement YAML as returned by get_setup_yaml, with masked secrets left masked"`
	Digest  string `json:"digest" validate:"required,max=128" jsonschema:"Digest from get_setup_yaml; a stale digest is rejected"`
}

// SaveYAMLOut is the digest of the saved file.
type SaveYAMLOut struct {
	Digest string `json:"digest"`
}

// SaveYAML validates and saves a masked YAML edit.
func (s *Service) SaveYAML(in SaveYAMLIn) (SaveYAMLOut, error) {
	update, err := s.prepareYAML(in.File, in.Content, in.Digest)
	if err != nil {
		return SaveYAMLOut{}, err
	}
	if err := SaveFile(update.path, update.raw, update.out); err != nil {
		return SaveYAMLOut{}, writeFail(err)
	}
	return SaveYAMLOut{Digest: Digest([]byte(update.path), update.out)}, nil
}

func writeFail(err error) error {
	if errors.Is(err, ErrChanged) {
		return fail.New(409, err.Error())
	}
	return fail.New(500, "Unable to save configuration")
}

// Digest is the edit digest of the loaded layers: a save must present the digest it read.
func (d *Draft) Digest() string { return d.digest }
