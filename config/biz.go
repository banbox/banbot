package config

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/colls"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/fsx"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
	"github.com/go-viper/mapstructure/v2"
	"go.uber.org/zap"
	"gopkg.in/yaml.v3"
)

func GetDataDir() string {
	if DataDir == "" {
		DataDir = ResolveDataDir("")
		if DataDir == "" {
			panic("env `BanDataDir` or args `-datadir` is required")
		}
	}
	return DataDir
}

func GetDataDirSafe() string {
	if DataDir == "" {
		DataDir = ResolveDataDir("")
	}
	return DataDir
}

// ResolveDataDir returns an absolute data directory from an explicit value or
// the BanDataDir environment variable. It does not read or mutate the legacy
// package-level DataDir, so runtime composition can resolve directories
// without installing process-wide configuration.
func ResolveDataDir(explicit string) string {
	value := strings.TrimSpace(explicit)
	if value == "" {
		value = strings.TrimSpace(os.Getenv("BanDataDir"))
	}
	if value == "" {
		return ""
	}
	absPath, err := filepath.Abs(value)
	if err != nil {
		panic(err)
	}
	return strings.TrimSpace(absPath)
}

func GetLogsDir() string {
	logDir := filepath.Join(GetDataDir(), "logs")
	err := fsx.EnsureDir(logDir, 0755)
	if err != nil {
		panic(err)
	}
	return logDir
}

func GetStratDir() string {
	if stratDir == "" {
		stratDir = getEnvPath("BanStratDir")
	}
	return stratDir
}

func getEnvPath(key string) string {
	envVal := strings.TrimSpace(os.Getenv(key))
	if envVal == "" {
		return ""
	}
	absPath, err := filepath.Abs(envVal)
	if err != nil {
		panic(err)
	}
	return strings.TrimSpace(absPath)
}

/*
GetConfig get config from args

args: NoDefault, Configs, TimeRange, MaxPoolSize, StakeAmount, StakePct, TimeFrames, Pairs
*/
func GetConfig(args *CmdArgs, showLog bool) (*Config, *errs.Error) {
	args.Init()
	spec, err := LoadRunSpec(args, showLog)
	if err != nil {
		return nil, err
	}
	return spec.Config().TimeSeriesConfig()
}

func UpdateLocal(configPaths []string, configData string, noDefault bool) *errs.Error {
	// 对于docker中启动，且传入了额外yml配置的，合并写入到config.local.yml，方便WebUI启动回测时保留额外的yml配置
	items := make([]string, 0, len(configPaths)+1)
	localCfgPath := filepath.Join(GetDataDir(), "config.local.yml")
	expected, readErr := os.ReadFile(localCfgPath)
	if readErr != nil && !os.IsNotExist(readErr) {
		return errs.New(errs.CodeIOReadFail, readErr)
	}
	if _, err := os.Stat(localCfgPath); err == nil && !noDefault {
		items = append(items, localCfgPath)
	}
	rawNum := len(items)
	if configData != "" {
		tmpFile, err := os.CreateTemp("", "config_data_*.yml")
		if err != nil {
			return errs.New(errs.CodeIOReadFail, err)
		}
		tmpPath := tmpFile.Name()
		items = append(items, tmpPath)

		// Write ConfigData to temporary file
		if _, err = tmpFile.WriteString(configData); err != nil {
			tmpFile.Close()
			os.Remove(tmpPath)
			return errs.New(errs.CodeIOWriteFail, err)
		}
		tmpFile.Close()
		defer os.Remove(tmpPath)
	}
	if len(configPaths) > 0 {
		for _, item := range configPaths {
			items = append(items, ParsePath(item))
		}
	}
	if len(items) == rawNum {
		return nil
	}
	content, err := MergeConfigPaths(items)
	if err != nil {
		return errs.New(errs.CodeIOReadFail, err)
	}
	if _, err := ParseUnifiedYAML([]byte(content), localCfgPath); err != nil {
		return err
	}
	return WriteConfigAtomic(localCfgPath, expected, []byte(content))
}

func ParseConfigs(paths []string, showLog bool) (*Config, *errs.Error) {
	unified, err := ParseUnifiedConfigs(paths, showLog)
	if err != nil {
		return nil, err
	}
	return unified.TimeSeriesConfig()
}
func ParseConfig(path string) (*Config, *errs.Error) {
	fileData, err := os.ReadFile(ParsePath(path))
	if err != nil {
		return nil, errs.NewFull(core.ErrIOReadFail, err, "Read %s Fail", path)
	}
	return ParseYmlConfig(fileData, path)
}

// knownBtKeys lists the `bt_*` yaml keys this build understands (from the Config struct tags).
func knownBtKeys() map[string]bool {
	known := map[string]bool{}
	t := reflect.TypeOf(Config{})
	for i := 0; i < t.NumField(); i++ {
		name := strings.Split(t.Field(i).Tag.Get("yaml"), ",")[0]
		if strings.HasPrefix(name, "bt_") {
			known[name] = true
		}
	}
	return known
}

// warnUnknownBtKeys (deploy guard) logs a WARN for every top-level `bt_*` key this banbot build does not know:
// such a key is silently ignored by the non-strict parser, i.e. the backtest would run WITHOUT the requested
// slippage / funding / gap handling (typically an older compile_version than the config expects).
func warnUnknownBtKeys(fileData []byte, path string) []string {
	var top map[string]interface{}
	if err := yaml.Unmarshal(fileData, &top); err != nil {
		return nil
	}
	known := knownBtKeys()
	var unknown []string
	for key := range top {
		if strings.HasPrefix(key, "bt_") && !known[key] {
			unknown = append(unknown, key)
		}
	}
	sort.Strings(unknown)
	for _, key := range unknown {
		log.Warn(fmt.Sprintf("unknown backtest config key %q in %s is IGNORED (banbot BtFeatureLevel=%d): the backtest runs without it; check compile_version/banbot version",
			key, path, core.BtFeatureLevel))
	}
	return unknown
}

func ParseYmlConfig(fileData []byte, path string) (*Config, *errs.Error) {
	warnUnknownBtKeys(fileData, path)
	unified, err := ParseUnifiedYAML(fileData, path)
	if err != nil {
		return nil, err
	}
	return unified.TimeSeriesConfig()
}
func extractLLMSection(rawData []byte) (map[string]interface{}, error) {
	var unpak map[string]interface{}
	if err := yaml.Unmarshal(rawData, &unpak); err != nil {
		return nil, err
	}
	if len(unpak) == 0 {
		return nil, nil
	}
	llmSection := make(map[string]interface{})
	if v, ok := unpak["llm_models"]; ok {
		llmSection["llm_models"] = SubstituteEnvValue(v)
	}
	if len(llmSection) == 0 {
		return nil, nil
	}
	return llmSection, nil
}

func applyLLMConfig(llmSection map[string]interface{}, res *Config) error {
	if llmSection == nil || res == nil {
		return nil
	}
	var cfg struct {
		LLMModels map[string]*LLMModelConfig `mapstructure:"llm_models"`
	}
	if err := mapstructure.Decode(llmSection, &cfg); err != nil {
		return err
	}
	if cfg.LLMModels != nil {
		res.LLMModels = cfg.LLMModels
	}
	return nil
}

// GetLLMModel returns LLM model configuration by name.
func (c *Config) GetLLMModel(name string) (*LLMModelConfig, error) {
	if c == nil || c.LLMModels == nil {
		return nil, fmt.Errorf("LLM model '%s' not found", name)
	}
	model, ok := c.LLMModels[name]
	if !ok {
		return nil, fmt.Errorf("LLM model '%s' not found", name)
	}
	return model, nil
}

// GetLLMModelNames returns LLM model names sorted in ascending order.
func (c *Config) GetLLMModelNames() []string {
	if c == nil || len(c.LLMModels) == 0 {
		return nil
	}
	names := make([]string, 0, len(c.LLMModels))
	for name := range c.LLMModels {
		if strings.TrimSpace(name) == "" {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func MergeConfigPaths(paths []string, skips ...string) (string, error) {
	var content string
	var err error
	if len(paths) > 1 {
		content, err = fsx.MergeYamlStr(paths, skips...)
		if err != nil {
			return "", err
		}
	} else if len(paths) == 1 {
		var data []byte
		data, err = os.ReadFile(paths[0])
		if err != nil {
			return "", err
		}
		content = string(data)
	}
	return content, nil
}

func (c *Config) Apply(args *CmdArgs) error {
	c.applyArguments(args)
	return c.applyTimeRange(args)
}

func (c *Config) applyTimeRange(args *CmdArgs) error {
	displayLocation, err := c.ResolveDisplayLocation(args.TimeZone)
	if err != nil {
		return err
	}
	location := time.UTC
	if args.hasTimeRange() || args.hasTimeStart() {
		location = displayLocation
	}
	var start, stop = int64(0), int64(0)
	if c.TimeStart != "" {
		start, err = btime.ParseTimeMSInLocation(c.TimeStart, location)
		if err != nil {
			return err
		}
		if c.TimeEnd != "" {
			stop, err = btime.ParseTimeMSInLocation(c.TimeEnd, location)
			if err != nil {
				return err
			}
		} else {
			stop = btime.UTCStamp()
		}
	} else if strings.TrimSpace(c.TimeRangeRaw) != "" {
		start, stop, err = parseTimeRange(c.TimeRangeRaw, location)
		if err != nil {
			return err
		}
	} else {
		return fmt.Errorf("`time_start` in yml is required")
	}
	c.TimeRange = &TimeTuple{start, stop}
	if c.HistoricalCoverage != nil {
		return c.HistoricalCoverage.Normalize(c.TimeRange)
	}
	return nil
}

func (c *Config) applyArguments(args *CmdArgs) {
	if args.BTStrictSet || args.ExplicitFlags["bt-strict"] {
		c.BTStrict = args.BTStrict
	}
	if args.hasTimeRange() {
		c.TimeRangeRaw = args.TimeRange
		c.TimeStart = ""
		c.TimeEnd = ""
	}
	if args.hasTimeStart() {
		c.TimeStart = args.TimeStart
		c.TimeEnd = args.TimeEnd
		c.TimeRangeRaw = ""
	}
	if args.MaxPoolSize > 0 {
		if c.Database == nil {
			c.Database = &DatabaseConfig{}
		}
		c.Database.MaxPoolSize = args.MaxPoolSize
	}
	if args.StakeAmount > 0 || args.ExplicitFlags["stake-amount"] {
		c.StakeAmount = args.StakeAmount
	}
	if args.StakePct > 0 || args.ExplicitFlags["stake-pct"] {
		c.StakePct = args.StakePct
	}
	// Parse TimeFrames field and populate RunTimeframes
	if c.TimeFrames != "" && len(c.RunTimeframes) == 0 {
		c.RunTimeframes = SplitTimeFrames(c.TimeFrames)
	}
	if len(args.TimeFrames) > 0 || args.ExplicitFlags["timeframes"] {
		c.RunTimeframes = args.TimeFrames
	}
	if len(args.Pairs) > 0 || args.ExplicitFlags["pairs"] {
		c.Pairs = args.Pairs
	}
}

// StaticPairs returns the explicit pair names of this configuration (`pairs` and `run_policy[].pairs`, as
// written) and whether a policy still selects instruments by a universe: a policy without its own pairs that
// has a universe, or that has no pairs to fall back to in `pairs`. Whether a market produces dynamically is
// decided per (policy, market) by goods.RefreshSelection; this answers only for the names written here.
func (c *Config) StaticPairs() ([]string, bool) {
	if c == nil {
		return nil, false
	}
	res := make([]string, 0, len(c.Pairs))
	res = append(res, c.Pairs...)
	dynamic := false
	for _, p := range c.RunPolicy {
		switch {
		case p == nil:
			dynamic = dynamic || len(c.Pairs) == 0
		case len(p.Pairs) > 0:
			res = append(res, p.Pairs...)
		case p.Universe != nil || len(c.Pairs) == 0:
			dynamic = true
		}
	}
	if len(res) == 0 {
		return nil, false
	}
	res, _ = colls.UniqueItems(res)
	return res, dynamic
}

func (p *StratPerfConfig) Validate() {
	if p.MinOdNum < 5 {
		p.MinOdNum = 5
	}
	if p.MaxOdNum == 0 {
		p.MaxOdNum = 30
	} else if p.MaxOdNum < 8 {
		p.MaxOdNum = 8
	}
	if p.MinJobNum == 0 {
		p.MinJobNum = 10
	} else if p.MinJobNum < 7 {
		p.MinJobNum = 7
	}
	if p.MidWeight == 0 {
		p.MidWeight = 0.3
	}
	if p.BadWeight == 0 {
		p.BadWeight = 0.15
	}
}

func ParsePath(path string) string {
	if strings.HasPrefix(path, "$") {
		path = strings.TrimLeft(path, "$\\/")
		return filepath.Join(GetDataDir(), path)
	} else if strings.HasPrefix(path, "@") {
		path = strings.TrimLeft(path, "@\\/")
		return filepath.Join(GetDataDir(), path)
	}
	return path
}

func (c *Config) DumpYaml() ([]byte, *errs.Error) {
	data, err_ := core.MarshalYaml(c)
	if err_ != nil {
		return nil, errs.New(errs.CodeMarshalFail, err_)
	}
	return data, nil
}

func (c *Config) HashCode() (string, *errs.Error) {
	cfgData, err2 := c.DumpYaml()
	if err2 != nil {
		return "", err2
	}
	return utils.MD5(cfgData)[:10], nil
}

func (c *Config) Strats() []string {
	resMap := make(map[string]bool)
	var result = make([]string, 0, 4)
	for _, p := range c.RunPolicy {
		if _, ok := resMap[p.Name]; !ok {
			resMap[p.Name] = true
			result = append(result, p.Name)
		}
	}
	return result
}

func (c *Config) RunTimeFrames() []string {
	resMap := make(map[string]bool)
	var result = make([]string, 0, 4)
	var requireRoot = false
	for _, p := range c.RunPolicy {
		if len(p.RunTimeframes) == 0 {
			requireRoot = true
			continue
		}
		for _, tf := range p.RunTimeframes {
			if _, ok := resMap[tf]; !ok {
				resMap[tf] = true
				result = append(result, tf)
			}
		}
	}
	if requireRoot {
		for _, tf := range c.RunTimeframes {
			if _, ok := resMap[tf]; !ok {
				resMap[tf] = true
				result = append(result, tf)
			}
		}
	}
	return result
}

func (c *Config) ShowPairs() string {
	var showPairs string
	if len(c.Pairs) > 0 {
		if len(c.Pairs) == 1 {
			showPairs = c.Pairs[0]
		} else {
			showPairs = fmt.Sprintf("num_%d", len(c.Pairs))
		}
	} else if len(c.PairFilters) > 0 {
		for _, f := range c.PairFilters {
			if f.Name == "OffsetFilter" {
				limit := utils.GetMapVal(f.Items, "limit", 0)
				if limit > 0 {
					showPairs = fmt.Sprintf("top_%d", limit)
				} else {
					rate := utils.GetMapVal(f.Items, "rate", float64(0))
					showPairs = fmt.Sprintf("top_%.0f", rate*100)
				}
			}
		}
	}
	return showPairs
}

func cloneBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// FreshEquity reports whether the backtest equity (curve and bankruptcy check) is read from the open orders now
// (BtFeatureLevel 12). Default on; only an explicit bt_fresh_equity: false selects the legacy cached-UnrealizedPOL curve.
func (c *Config) FreshEquity() bool {
	return c == nil || c.BTFreshEquity == nil || *c.BTFreshEquity
}

// Values of bt_rules_before_first.
const (
	BtRulesRelaxed  = "relaxed"
	BtRulesEarliest = "earliest"
)

// RulesBeforeFirst is the bt_rules_before_first policy (BtFeatureLevel 18): what a backtest applies at times before
// the earliest stored rule version of an instrument. The default is BtRulesRelaxed.
func (c *Config) RulesBeforeFirst() string {
	if c == nil || c.BTRulesBeforeFirst == "" {
		return BtRulesRelaxed
	}
	return c.BTRulesBeforeFirst
}

func (c *Config) validateBtRules() *errs.Error {
	switch c.BTRulesBeforeFirst {
	case "", BtRulesRelaxed, BtRulesEarliest:
	default:
		return errs.NewMsg(core.ErrBadConfig, "bt_rules_before_first must be %s or %s, got %q", BtRulesRelaxed, BtRulesEarliest, c.BTRulesBeforeFirst)
	}
	if c.BTRulesFloorNotional < 0 || c.BTRulesFloorQty < 0 || math.IsNaN(c.BTRulesFloorNotional) || math.IsNaN(c.BTRulesFloorQty) {
		return errs.NewMsg(core.ErrBadConfig, "bt_rules_floor_notional and bt_rules_floor_qty must be >= 0")
	}
	return nil
}

func (c *Config) Clone() *Config {
	res := &Config{
		Name:                  c.Name,
		Env:                   c.Env,
		Leverage:              c.Leverage,
		MarginMode:            c.MarginMode,
		LimitVolSecs:          c.LimitVolSecs,
		PutLimitSecs:          c.PutLimitSecs,
		AccountPullSecs:       c.AccountPullSecs,
		Markets:               cloneMarketConfigs(c.Markets),
		Venues:                cloneNestedConfigMap(c.Venues),
		BaseCurrency:          c.BaseCurrency,
		PeggedCurrencies:      slices.Clone(c.PeggedCurrencies),
		OdBookTtl:             c.OdBookTtl,
		StopEnterBars:         c.StopEnterBars,
		ConcurNum:             c.ConcurNum,
		OrderType:             c.OrderType,
		PreFire:               c.PreFire,
		MarginAddRate:         c.MarginAddRate,
		ChargeOnBomb:          c.ChargeOnBomb,
		TakeOverStrat:         c.TakeOverStrat,
		CloseOnStuck:          c.CloseOnStuck,
		StakeAmount:           c.StakeAmount,
		StakePct:              c.StakePct,
		MaxStakeAmt:           c.MaxStakeAmt,
		OpenVolRate:           c.OpenVolRate,
		MinOpenRate:           c.MinOpenRate,
		BTNetCost:             c.BTNetCost,
		BTLegacyIntrabar:      c.BTLegacyIntrabar,
		BTLegacyOrderMetrics:  c.BTLegacyOrderMetrics,
		BTLegacyWallet:        c.BTLegacyWallet,
		BTNoKlineDownload:     c.BTNoKlineDownload,
		BTSlippageBps:         c.BTSlippageBps,
		BTFundingApr:          c.BTFundingApr,
		BTLegacyApproxFunding: c.BTLegacyApproxFunding,
		BTGapBars:             c.BTGapBars,
		BTBarOrderSeed:        c.BTBarOrderSeed,
		BTGapMinHours:         c.BTGapMinHours,
		BTDelistPenaltyBps:    c.BTDelistPenaltyBps,
		BTRulesBeforeFirst:    c.BTRulesBeforeFirst,
		BTRulesFloorNotional:  c.BTRulesFloorNotional,
		BTRulesFloorQty:       c.BTRulesFloorQty,
		BTFreshEquity:         cloneBoolPtr(c.BTFreshEquity),
		BTStrict:              c.BTStrict,
		BTRecordSignals:       c.BTRecordSignals,
		HistoricalCoverage:    c.HistoricalCoverage.Clone(),
		RelaySimUnFinish:      c.RelaySimUnFinish,
		NTPLangCode:           c.NTPLangCode,
		ShowLangCode:          c.ShowLangCode,
		DisplayTimezone:       c.DisplayTimezone,
		OrderBarMax:           c.OrderBarMax,
		MaxOpenOrders:         c.MaxOpenOrders,
		MaxSimulOpen:          c.MaxSimulOpen,
		OrderGuard:            c.OrderGuard.Clone(),
		WalletAmounts:         c.WalletAmounts,
		FxRates:               maps.Clone(c.FxRates),
		DrawBalanceOver:       c.DrawBalanceOver,
		FatalStop:             c.FatalStop,
		FatalStopHours:        c.FatalStopHours,
		TimeRangeRaw:          c.TimeRangeRaw,
		TimeStart:             c.TimeStart,
		TimeEnd:               c.TimeEnd,
		TimeRange:             c.TimeRange,
		TimeFrames:            c.TimeFrames,
		RunTimeframes:         c.RunTimeframes,
		KlineSource:           c.KlineSource,
		WatchJobs:             c.WatchJobs,
		RunPolicy:             c.RunPolicy,
		StratPerf:             c.StratPerf,
		Pairs:                 c.Pairs,
		PairMgr:               c.PairMgr,
		PairFilters:           c.PairFilters,
		SpiderAddr:            c.SpiderAddr,
		Webhook:               c.Webhook,
		Accounts:              c.Accounts,
		SignalPush:            c.SignalPush.Clone(),
	}
	if c.BTInLive != nil {
		item := *c.BTInLive
		item.MailTo = slices.Clone(c.BTInLive.MailTo)
		res.BTInLive = &item
	}
	if c.Database != nil {
		item := *c.Database
		res.Database = &item
	}
	if c.LLMModels != nil {
		res.LLMModels = make(map[string]*LLMModelConfig, len(c.LLMModels))
		for name, model := range c.LLMModels {
			if model == nil {
				res.LLMModels[name] = nil
				continue
			}
			item := *model
			item.Extend = cloneConfigValue(model.Extend)
			item.Payload = cloneStringMap(model.Payload)
			if model.Temperature != nil {
				temperature := *model.Temperature
				item.Temperature = &temperature
			}
			res.LLMModels[name] = &item
		}
	}
	return res
}

/*
Desensitize
屏蔽配置对象中的敏感信息
database.url
accounts.*.(prod|test) (the whole credential block: api_key, api_secret, password, uid, token, extra)
venues.*, markets.*.options (may carry tokens)
rpc_channels.*.*secret
signal_push.secret
api_server.jwt_secret_key
api_server.users[*].{pwd,pwd_hash}
llm_models.*.api_key
*/
func (c *Config) Desensitize() *Config {
	var res = c.Clone()

	res.Accounts = cloneAccountConfigs(c.Accounts)
	for _, account := range res.Accounts {
		if account != nil {
			account.Prod, account.Test = nil, nil
			account.APIServer = nil
		}
	}
	res.Venues = nil
	for _, market := range res.Markets {
		if market != nil {
			market.Options = nil
		}
	}

	// 处理数据库配置
	if c.Database != nil {
		item := *c.Database
		item.Url = ""
		res.Database = &item
	}

	// 处理RPC通道配置
	if c.RPCChannels != nil {
		res.RPCChannels = make(map[string]map[string]interface{}, len(c.RPCChannels))
		for channelName, channelConfig := range c.RPCChannels {
			chlType := utils.GetMapVal(channelConfig, "type", "")
			resChannel := cloneStringMap(channelConfig)
			for key := range resChannel {
				if strings.Contains(strings.ToLower(key), "secret") {
					delete(resChannel, key)
				}
			}
			if chlType == "wework" {
				delete(resChannel, "corp_id")
			} else if chlType == "telegram" {
				delete(resChannel, "token")
				delete(resChannel, "chat_id")
			}
			res.RPCChannels[channelName] = resChannel
		}
	}

	res.Mail = nil
	if res.SignalPush != nil {
		res.SignalPush.Secret = ""
	}

	// 处理API服务器配置
	if c.APIServer != nil {
		item := *c.APIServer
		item.JWTSecretKey = ""
		item.Turnstile.SecretKey = ""
		item.MCP.GatewayRead = nil
		item.MCP.GatewayLink = nil
		item.CORSOrigins = slices.Clone(c.APIServer.CORSOrigins)
		if c.APIServer.Users != nil {
			item.Users = make([]*UserConfig, len(c.APIServer.Users))
			for i, user := range c.APIServer.Users {
				if user != nil {
					userCopy := *user
					userCopy.Password = ""
					userCopy.PasswordHash = ""
					userCopy.AllowIPs = slices.Clone(user.AllowIPs)
					userCopy.AccRoles = maps.Clone(user.AccRoles)
					item.Users[i] = &userCopy
				}
			}
		}
		res.APIServer = &item
	}
	for _, model := range res.LLMModels {
		if model != nil {
			model.APIKey = ""
		}
	}

	return res
}

// ID return name_index
func (c *RunPolicyConfig) ID() string {
	if c.Index <= 0 {
		return c.Name
	}
	return fmt.Sprintf("%s_%d", c.Name, c.Index+1)
}

func (c *RunPolicyConfig) Key() string {
	name := c.Name
	dirt := c.OdDirt()
	if dirt == core.OdDirtLong {
		name += ":l"
	} else if dirt == core.OdDirtShort {
		name += ":s"
	}
	tfStr := strings.Join(c.RunTimeframes, "|")
	pairStr := strings.Join(c.Pairs, "|")
	return fmt.Sprintf("%s/%s/%s", name, tfStr, pairStr)
}

func (c *RunPolicyConfig) OdDirt() int {
	dirt := core.OdDirtBoth
	text := strings.TrimSpace(c.Dirt)
	c.Dirt = text
	if text == "long" {
		dirt = core.OdDirtLong
	} else if text == "short" {
		dirt = core.OdDirtShort
	} else if text != "" && text != "any" {
		panic(fmt.Sprintf("unknown run_policy dirt: %v", text))
	}
	return dirt
}

func (c *RunPolicyConfig) Param(k string, dv float64) float64 {
	if v, ok := c.Params[k]; ok {
		return v
	}
	return dv
}

func (c *RunPolicyConfig) Def(k string, dv float64, p *core.Param) float64 {
	val := c.Param(k, dv)
	if p == nil {
		return val
	}
	if p.Mean == 0 {
		p.Mean = dv
	}
	if p.VType == core.VTypeNorm && p.Rate == 0 {
		p.Rate = 1
	}
	if p.Name == "" {
		p.Name = k
	}
	if c.defs == nil {
		c.defs = make(map[string]*core.Param)
	}
	c.defs[k] = p
	return val
}

func (c *RunPolicyConfig) DefInt(k string, dv int, p *core.Param) int {
	val := c.Param(k, float64(dv))
	if p == nil {
		return int(math.Round(val))
	}
	if p.Mean == 0 {
		p.Mean = float64(dv)
	}
	// 确保每个整数命中概率基本一致
	p.Min = math.Round(p.Min) - 0.49
	p.Max = math.Round(p.Max) + 0.49
	p.IsInt = true
	if p.VType == core.VTypeNorm && p.Rate == 0 {
		p.Rate = 1
	}
	if p.Name == "" {
		p.Name = k
	}
	if c.defs == nil {
		c.defs = make(map[string]*core.Param)
	}
	c.defs[k] = p
	return int(math.Round(val))
}

func normalizeBadParamMessage(msg string) string {
	msg = strings.TrimSpace(msg)
	for strings.HasPrefix(msg, "[BadConfig]") {
		msg = strings.TrimSpace(strings.TrimPrefix(msg, "[BadConfig]"))
	}
	if msg == "" {
		return "strategy parameter constraint failed"
	}
	return msg
}

// NewBadParamError builds a typed BadConfig error for a strategy parameter constraint failure.
func NewBadParamError(policy, msg string) *BadParamError {
	clean := normalizeBadParamMessage(msg)
	return &BadParamError{
		Policy:  policy,
		Message: clean,
		Err:     errs.NewMsg(core.ErrBadConfig, "%s", clean),
	}
}

func (e *BadParamError) Error() string {
	if e == nil {
		return ""
	}
	if e.Err != nil {
		return e.Err.Short()
	}
	return "[BadConfig] " + normalizeBadParamMessage(e.Message)
}

func (e *BadParamError) Unwrap() error {
	if e == nil || e.Err == nil {
		return nil
	}
	return e.Err
}

// BanError returns the underlying *errs.Error with code core.ErrBadConfig.
func (e *BadParamError) BanError() *errs.Error {
	if e == nil {
		return nil
	}
	if e.Err != nil && e.Err.Code == core.ErrBadConfig {
		return e.Err
	}
	return errs.NewMsg(core.ErrBadConfig, "%s", normalizeBadParamMessage(e.Message))
}

// AsBadParamError extracts a *BadParamError from a recovered value or wrapped error.
func AsBadParamError(value any) (*BadParamError, bool) {
	if value == nil {
		return nil, false
	}
	if bpe, ok := value.(*BadParamError); ok && bpe != nil {
		return bpe, true
	}
	if err, ok := value.(error); ok {
		var bpe *BadParamError
		if errors.As(err, &bpe) && bpe != nil {
			return bpe, true
		}
	}
	return nil, false
}

// CoerceBadParamError converts a non-runtime strategy constructor panic into a *BadParamError.
func CoerceBadParamError(pol *RunPolicyConfig, recovered any) *BadParamError {
	var polID string
	if pol != nil {
		polID = pol.ID()
	}
	if bpe, ok := AsBadParamError(recovered); ok {
		if bpe.Policy == "" && polID != "" {
			copied := *bpe
			copied.Policy = polID
			return &copied
		}
		return bpe
	}
	if banErr, ok := recovered.(*errs.Error); ok && banErr != nil {
		if banErr.Code == core.ErrBadConfig {
			return &BadParamError{
				Policy:  polID,
				Message: normalizeBadParamMessage(banErr.Message()),
				Err:     banErr,
			}
		}
		return NewBadParamError(polID, banErr.Message())
	}
	if err, ok := recovered.(error); ok {
		var banErr *errs.Error
		if errors.As(err, &banErr) && banErr != nil {
			if banErr.Code == core.ErrBadConfig {
				return &BadParamError{
					Policy:  polID,
					Message: normalizeBadParamMessage(banErr.Message()),
					Err:     banErr,
				}
			}
			return NewBadParamError(polID, banErr.Message())
		}
		return NewBadParamError(polID, err.Error())
	}
	return NewBadParamError(polID, fmt.Sprint(recovered))
}

// Require asserts a parameter constraint inside a strategy constructor.
// When cond is false, it panics with *BadParamError (core.ErrBadConfig).
func (c *RunPolicyConfig) Require(cond bool, msg string) {
	if cond {
		return
	}
	var policy string
	if c != nil {
		policy = c.ID()
	}
	panic(NewBadParamError(policy, msg))
}

// Requiref asserts a parameter constraint with printf-style formatting.
func (c *RunPolicyConfig) Requiref(cond bool, format string, args ...any) {
	if cond {
		return
	}
	c.Require(false, fmt.Sprintf(format, args...))
}

func (c *RunPolicyConfig) IsInt(k string) bool {
	if p, ok := c.defs[k]; ok {
		return p.IsInt
	}
	return false
}

func (c *RunPolicyConfig) HyperParams() []*core.Param {
	res := make([]*core.Param, 0, len(c.defs))
	for _, p := range c.defs {
		res = append(res, p)
	}
	// map order is random: a seeded sampler must see the parameters in a fixed order
	slices.SortFunc(res, func(a, b *core.Param) int { return strings.Compare(a.Name, b.Name) })
	return res
}

// MergeDefsFrom copies hyper-param definitions from o that c does not define yet (existing defs win).
func (c *RunPolicyConfig) MergeDefsFrom(o *RunPolicyConfig) {
	if o == nil || len(o.defs) == 0 {
		return
	}
	if c.defs == nil {
		c.defs = make(map[string]*core.Param, len(o.defs))
	}
	for k, v := range o.defs {
		if _, ok := c.defs[k]; !ok {
			item := *v
			c.defs[k] = &item
		}
	}
}

/*
KeepHyperOnly Only keep the given hyperparameters for optimization and remove other hyperparameters
*/
func (c *RunPolicyConfig) KeepHyperOnly(keys ...string) {
	var res = make(map[string]*core.Param)
	for _, k := range keys {
		if v, ok := c.defs[k]; ok {
			res[k] = v
		}
	}
	c.defs = res
}

func (c *RunPolicyConfig) ToYaml() string {
	data, err := core.MarshalYaml([]*RunPolicyConfig{c})
	if err != nil {
		panic(fmt.Sprintf("marshal run policy fail: %v", err))
	}
	text := strings.TrimSuffix(string(data), "\n")
	return "  " + strings.ReplaceAll(text, "\n", "\n  ") + "\n"
}

func (c *RunPolicyConfig) Clone() *RunPolicyConfig {
	res := *c
	res.Markets = slices.Clone(c.Markets)
	res.RunTimeframes = slices.Clone(c.RunTimeframes)
	res.Pairs = slices.Clone(c.Pairs)
	res.Universe = c.Universe.Clone()
	res.Params = maps.Clone(c.Params)
	if c.MinTfScore != nil {
		value := *c.MinTfScore
		res.MinTfScore = &value
	}
	res.PairParams = make(map[string]map[string]float64, len(c.PairParams))
	for pair, params := range c.PairParams {
		res.PairParams[pair] = maps.Clone(params)
	}
	res.Filters = make([]*CommonPairFilter, len(c.Filters))
	for i, filter := range c.Filters {
		if filter != nil {
			item := *filter
			item.Items = cloneStringMap(filter.Items)
			res.Filters[i] = &item
		}
	}
	if c.StratPerf != nil {
		item := *c.StratPerf
		res.StratPerf = &item
	}
	res.More = cloneStringMap(c.More)
	res.defs = make(map[string]*core.Param, len(c.defs))
	for name, def := range c.defs {
		if def != nil {
			item := *def
			res.defs[name] = &item
		}
	}
	return &res
}

func cloneStringMap(src map[string]interface{}) map[string]interface{} {
	if src == nil {
		return nil
	}
	res := make(map[string]interface{}, len(src))
	for key, val := range src {
		res[key] = cloneConfigValue(val)
	}
	return res
}

func cloneAccountConfigs(src map[string]*AccountConfig) map[string]*AccountConfig {
	return cloneAccountConfigsWithStake(src, false)
}

// CloneAccountConfigsForRuntime copies account configuration for a Runtime
// owner while preserving the execution-owned stake amount. The ordinary
// configuration snapshot intentionally clears StakePctAmt because that field
// is mutable runtime state in the legacy/hyper-opt lifecycle.
func CloneAccountConfigsForRuntime(src map[string]*AccountConfig) map[string]*AccountConfig {
	return cloneAccountConfigsWithStake(src, true)
}

func cloneAccountConfigsWithStake(src map[string]*AccountConfig, preserveStakePctAmt bool) map[string]*AccountConfig {
	if src == nil {
		return nil
	}
	res := make(map[string]*AccountConfig, len(src))
	for name, account := range src {
		if account == nil {
			res[name] = nil
			continue
		}
		item := *account
		if !preserveStakePctAmt {
			item.StakePctAmt = 0
		}
		item.RPCChannels = make([]map[string]interface{}, len(account.RPCChannels))
		for i, channel := range account.RPCChannels {
			item.RPCChannels[i] = cloneStringMap(channel)
		}
		if account.APIServer != nil {
			apiServer := *account.APIServer
			item.APIServer = &apiServer
		}
		item.Prod, item.Test = account.Prod.Clone(), account.Test.Clone()
		res[name] = &item
	}
	return res
}

func cloneConfigValue(val interface{}) interface{} {
	cloned := cloneConfigReflect(reflect.ValueOf(val))
	if !cloned.IsValid() {
		return nil
	}
	return cloned.Interface()
}

func cloneConfigReflect(val reflect.Value) reflect.Value {
	if !val.IsValid() || !val.CanInterface() {
		return val
	}
	switch val.Kind() {
	case reflect.Interface:
		if val.IsNil() {
			return reflect.Zero(val.Type())
		}
		res := reflect.New(val.Type()).Elem()
		res.Set(cloneConfigReflect(val.Elem()))
		return res
	case reflect.Map:
		if val.IsNil() {
			return reflect.Zero(val.Type())
		}
		res := reflect.MakeMapWithSize(val.Type(), val.Len())
		iter := val.MapRange()
		for iter.Next() {
			res.SetMapIndex(cloneConfigReflect(iter.Key()), cloneConfigReflect(iter.Value()))
		}
		return res
	case reflect.Slice:
		if val.IsNil() {
			return reflect.Zero(val.Type())
		}
		res := reflect.MakeSlice(val.Type(), val.Len(), val.Len())
		for i := 0; i < val.Len(); i++ {
			res.Index(i).Set(cloneConfigReflect(val.Index(i)))
		}
		return res
	case reflect.Array:
		res := reflect.New(val.Type()).Elem()
		for i := 0; i < val.Len(); i++ {
			res.Index(i).Set(cloneConfigReflect(val.Index(i)))
		}
		return res
	case reflect.Ptr:
		if val.IsNil() {
			return reflect.Zero(val.Type())
		}
		res := reflect.New(val.Type().Elem())
		res.Elem().Set(cloneConfigReflect(val.Elem()))
		return res
	case reflect.Struct:
		res := reflect.New(val.Type()).Elem()
		res.Set(val)
		for i := 0; i < val.NumField(); i++ {
			src, dst := val.Field(i), res.Field(i)
			if !src.CanInterface() || !dst.CanSet() {
				continue
			}
			dst.Set(cloneConfigReflect(src))
		}
		return res
	default:
		return val
	}
}

// PairDup returns the policy with the parameters of one instrument: `pair_params` keyed `market@symbol`, else
// keyed by the plain symbol. market is the label of the instrument's market ("" = none). The boolean reports
// whether the instrument has its own parameters.
func (c *RunPolicyConfig) PairDup(market, symbol string) (*RunPolicyConfig, bool) {
	params := c.PairParams[market+"@"+symbol]
	if len(params) == 0 {
		params = c.PairParams[symbol]
	}
	isDiff := true
	if len(params) == 0 {
		params = c.Params
		isDiff = false
	}
	res := c.Clone()
	res.Params = params
	return res, isDiff
}

// LoadPerfsWithCoreState loads persisted strategy performance into the
// supplied runtime state.
func LoadPerfsWithCoreState(inDir string, state *core.State, perfCfg *StratPerfConfig) {
	if state == nil || perfCfg == nil || !perfCfg.Enable {
		return
	}
	inPath := fmt.Sprintf("%s/strat_perfs.yml", inDir)
	_, err_ := os.Stat(inPath)
	if err_ != nil {
		return
	}
	data, err_ := os.ReadFile(inPath)
	if err_ != nil {
		log.Error("read strat_perfs.yml fail", zap.Error(err_))
		return
	}
	var unpak map[string]map[string]interface{}
	err_ = yaml.Unmarshal(data, &unpak)
	if err_ != nil {
		log.Error("unmarshal strat_perfs fail", zap.Error(err_))
		return
	}
	loadedSta := make(map[string]*core.PerfSta, len(unpak))
	loadedPerfs := make(map[string]*core.JobPerf)
	for strat, cfg := range unpak {
		sta := &core.PerfSta{}
		err_ = mapstructure.Decode(cfg, sta)
		if err_ != nil {
			log.Error(fmt.Sprintf("decode %s fail", strat), zap.Error(err_))
			continue
		}
		loadedSta[strat] = sta
		perfVal, ok := cfg["perf"]
		if ok && perfVal != nil {
			var perf = map[string]string{}
			err_ = mapstructure.Decode(perfVal, &perf)
			if err_ != nil {
				log.Error(fmt.Sprintf("decode %s.perf fail", strat), zap.Error(err_))
				continue
			}
			for pairTf, arrStr := range perf {
				arr := strings.Split(arrStr, "|")
				if len(arr) < 3 {
					log.Error(fmt.Sprintf("decode %s.%s fail: invalid performance value", strat, pairTf))
					continue
				}
				num, _ := strconv.Atoi(arr[0])
				profit, _ := strconv.ParseFloat(arr[1], 64)
				score, _ := strconv.ParseFloat(arr[2], 64)
				loadedPerfs[fmt.Sprintf("%s_%s", strat, pairTf)] = &core.JobPerf{
					Num:       num,
					TotProfit: profit,
					Score:     score,
				}
			}
		}
	}
	state.WithPerformance(func(jobPerfs map[string]*core.JobPerf, stratPerfSta map[string]*core.PerfSta) {
		for key, sta := range loadedSta {
			stratPerfSta[key] = sta
		}
		for key, perf := range loadedPerfs {
			jobPerfs[key] = perf
		}
	})
	log.Info("load strat_perfs ok", zap.String("path", inPath))
}

// ParseTimeRange parses time range string in format "YYYYMMDD-YYYYMMDD"
func ParseTimeRange(timeRange string) (int64, int64, error) {
	return parseTimeRange(timeRange, time.UTC)
}

func parseTimeRange(timeRange string, location *time.Location) (int64, int64, error) {
	separator := "-"
	if strings.Contains(timeRange, "..") {
		separator = ".."
	}
	parts := strings.Split(timeRange, separator)
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("invalid time range format: %s", timeRange)
	}
	startMS, err := btime.ParseTimeMSInLocation(parts[0], location)
	if err != nil {
		return 0, 0, err
	}
	stopMS, err := btime.ParseTimeMSInLocation(parts[1], location)
	return startMS, stopMS, err
}

func GetExportConfig(path string) (*ExportConfig, *errs.Error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errs.New(errs.CodeIOReadFail, err)
	}

	var cfg ExportConfig
	if err = yaml.Unmarshal(data, &cfg); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	if err = cfg.Validate(); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	return &cfg, nil
}

// Validate checks every selector of the export file.
func (c *ExportConfig) Validate() error {
	for _, item := range c.Klines {
		if item != nil && item.MarketSymbolsRange != nil {
			if err := item.MarketSymbolsRange.MarketRange.Validate(); err != nil {
				return err
			}
		}
	}
	for _, item := range c.AdjFactors {
		if item != nil {
			if err := item.MarketRange.Validate(); err != nil {
				return err
			}
		}
	}
	for _, item := range c.Calendars {
		if err := item.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (tr *TimeTuple) Clone() *TimeTuple {
	return &TimeTuple{
		StartMS: tr.StartMS,
		EndMS:   tr.EndMS,
	}
}

func ReadLangFile(lang, name string) (string, error) {
	return ReadLangFileFrom(GetDataDir(), lang, name)
}

func ReadLangFileFrom(resDir, lang, name string) (string, error) {
	path := filepath.Join(resDir, lang, name)
	if !fsx.Exists(path) {
		path2 := filepath.Join(resDir, "en-US", name)
		if !fsx.Exists(path2) {
			return "", fmt.Errorf("lang file not found: %s", path)
		}
		path = path2
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return string(content), nil
}

var (
	langMsgs = map[string]map[string]string{}
)

// SetLangMsgs 设置多语言消息，用于外部模块注入自己的多语言文本
// msgs 格式: map[code]map[lang]text
func SetLangMsgs(msgs map[string]map[string]string) {
	for code, langMap := range msgs {
		if existing, ok := langMsgs[code]; ok {
			for lang, text := range langMap {
				existing[lang] = text
			}
		} else {
			langMsgs[code] = langMap
		}
	}
}

func LoadLangMessages() {
	langCodes := []string{"zh-CN", "en-US"}
	for _, lang := range langCodes {
		text, err := ReadLangFile(lang, "messages.json")
		if err != nil {
			log.Error("load lang message fail", zap.String("lang", lang), zap.Error(err))
			continue
		}
		var data = make(map[string]string)
		err = utils.UnmarshalString(text, &data, utils.JsonNumDefault)
		if err != nil {
			log.Error("parse lang message fail", zap.String("lang", lang), zap.Error(err))
		} else {
			for code, val := range data {
				langMap, ok := langMsgs[code]
				if !ok {
					langMap = make(map[string]string)
					langMsgs[code] = langMap
				}
				langMap[lang] = val
			}
		}
	}
}

func GetLangMsgBy(lang, code, defVal string) string {
	if lang == "" {
		lang = "zh-CN"
	}
	langMap, ok := langMsgs[code]
	if ok {
		text, ok := langMap[lang]
		if ok {
			return text
		}
		if text, ok := pickFallbackLang(langMap); ok {
			return text
		}
	}
	if defVal != "" {
		return defVal
	}
	return code
}

// pickFallbackLang deterministically picks a fallback text: en-US, zh-CN first, then the smallest key.
func pickFallbackLang(langMap map[string]string) (string, bool) {
	for _, l := range []string{"en-US", "zh-CN"} {
		if text, ok := langMap[l]; ok {
			return text, true
		}
	}
	if len(langMap) == 0 {
		return "", false
	}
	keys := make([]string, 0, len(langMap))
	for k := range langMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return langMap[keys[0]], true
}

// SplitTimeFrames split comma-separated timeframes string to []string
func SplitTimeFrames(timeframes string) []string {
	if timeframes == "" {
		return []string{}
	}
	parts := strings.Split(timeframes, ",")
	result := make([]string, 0, len(parts))
	for _, tf := range parts {
		tf = strings.TrimSpace(tf)
		if tf != "" {
			result = append(result, tf)
		}
	}
	return result
}

// Clone returns a copy; a nil receiver gives nil.
func (c *OrderGuardConfig) Clone() *OrderGuardConfig {
	if c == nil {
		return nil
	}
	res := *c
	return &res
}

// Clone returns a deep copy; a nil receiver gives nil.
func (c *SignalPushConfig) Clone() *SignalPushConfig {
	if c == nil {
		return nil
	}
	res := *c
	res.Accounts = slices.Clone(c.Accounts)
	res.Strategies = slices.Clone(c.Strategies)
	return &res
}

// String never includes the secret, so a logged config can not leak it.
func (c *SignalPushConfig) String() string {
	if c == nil {
		return "signal_push<nil>"
	}
	return fmt.Sprintf("signal_push{enable:%v addr:%s accounts:%v strategies:%v max_delay_secs:%d}",
		c.Enable, c.Addr, c.Accounts, c.Strategies, c.MaxDelaySecs)
}
