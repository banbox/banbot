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
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm"
	utils2 "github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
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
	err := utils2.EnsureDir(logDir, 0755)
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

func LoadConfig(args *CmdArgs) *errs.Error {
	if Loaded {
		return nil
	}
	cfg, err := GetConfig(args, true)
	if err != nil {
		return err
	}
	return ApplyConfig(args, cfg)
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
		llmSection["llm_models"] = llm.SubstituteEnvValue(v)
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
		LLMModels map[string]*llm.LLMModelConfig `mapstructure:"llm_models"`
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
func (c *Config) GetLLMModel(name string) (*llm.LLMModelConfig, error) {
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
		content, err = utils2.MergeYamlStr(paths, skips...)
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

func ApplyConfig(args *CmdArgs, c *Config) *errs.Error {
	if err := validateTimeSeriesPolicies(c.RunPolicy); err != nil {
		return err
	}
	if c.APIServer != nil && c.APIServer.Enable {
		if err := c.APIServer.Validate(); err != nil {
			return errs.New(core.ErrBadConfig, err)
		}
	}
	location, timeErr := c.ResolveDisplayLocation(args.TimeZone)
	if timeErr != nil {
		return errs.New(core.ErrBadConfig, timeErr)
	}
	btime.LocShow = location
	Loaded = true
	Name = c.Name
	Args = args
	runtimeAccounts := c.Accounts
	Data = *c
	Data.Accounts = cloneAccountConfigs(runtimeAccounts)
	if args.DataDir != "" {
		DataDir = args.DataDir
	}
	core.SetRunEnv(c.Env)
	Leverage = c.Leverage
	LimitVolSecs = c.LimitVolSecs
	if LimitVolSecs == 0 {
		LimitVolSecs = 10
	}
	PutLimitSecs = c.PutLimitSecs
	if PutLimitSecs == 0 {
		PutLimitSecs = 180
	}
	AccountPullSecs = c.AccountPullSecs
	if AccountPullSecs == 0 {
		AccountPullSecs = 60
	}
	if c.Exchange == nil {
		return errs.NewMsg(core.ErrBadConfig, "exchange in yaml is required")
	}
	core.ExgName = c.Exchange.Name
	core.Market = c.MarketType
	if core.Market == banexg.MarketSpot || core.Market == banexg.MarketMargin {
		c.ContractType = ""
	} else if c.ContractType == "" {
		c.ContractType = banexg.MarketSwap
	}
	core.ContractType = c.ContractType
	OdBookTtl = c.OdBookTtl
	if OdBookTtl == 0 {
		OdBookTtl = 500
	}
	StopEnterBars = c.StopEnterBars
	core.ConcurNum = c.ConcurNum
	if core.ConcurNum == 0 {
		core.ConcurNum = 2
	}
	OrderType = c.OrderType
	PreFire = c.PreFire
	MarginAddRate = c.MarginAddRate
	if MarginAddRate == 0 {
		MarginAddRate = 0.66
	}
	ChargeOnBomb = c.ChargeOnBomb
	TakeOverStrat = c.TakeOverStrat
	CloseOnStuck = c.CloseOnStuck
	if CloseOnStuck == 0 {
		CloseOnStuck = 20
	}
	StakeAmount = c.StakeAmount
	StakePct = c.StakePct
	MaxStakeAmt = c.MaxStakeAmt
	OpenVolRate = c.OpenVolRate
	if OpenVolRate == 0 {
		OpenVolRate = 1
	}
	MinOpenRate = c.MinOpenRate
	if MinOpenRate == 0 {
		MinOpenRate = 0.5
	}
	if c.LowCostAction != "" {
		if _, ok := core.LowCostVals[c.LowCostAction]; !ok {
			return errs.NewMsg(core.ErrBadConfig, "invalid low_cost_action: %s", c.LowCostAction)
		}
	}
	LowCostAction = c.LowCostAction
	BTNetCost = c.BTNetCost
	HistoricalCoverage = c.HistoricalCoverage
	if BTNetCost == 0 {
		BTNetCost = 15
	}
	RelaySimUnFinish = c.RelaySimUnFinish
	NTPLangCode = c.NTPLangCode
	if NTPLangCode == "" {
		NTPLangCode = "none"
	}
	ShowLangCode = c.ShowLangCode
	if ShowLangCode == "" {
		ShowLangCode = "zh-CN"
	}
	BTInLive = c.BTInLive
	if BTInLive == nil {
		BTInLive = &BtInLiveConfig{}
	}
	OrderBarMax = c.OrderBarMax
	if OrderBarMax == 0 {
		OrderBarMax = 500
	}
	MaxOpenOrders = c.MaxOpenOrders
	MaxSimulOpen = c.MaxSimulOpen
	WalletAmounts = c.WalletAmounts
	DrawBalanceOver = c.DrawBalanceOver
	StakeCurrency = c.StakeCurrency
	if len(StakeCurrency) == 0 {
		panic("config `stake_currency` cannot be empty")
	}
	StakeCurrencyMap = make(map[string]bool)
	for _, curr := range c.StakeCurrency {
		StakeCurrencyMap[curr] = true
	}
	FatalStop = make(map[int]float64)
	if len(c.FatalStop) > 0 {
		for text, rate := range c.FatalStop {
			mins, err_ := strconv.Atoi(text)
			if err_ != nil || mins < 1 {
				panic("config fatal_stop." + text + " invalid, must be int >= 1")
			}
			FatalStop[mins] = rate
		}
	}
	if c.FatalStopHours == 0 {
		c.FatalStopHours = 8
	}
	FatalStopHours = c.FatalStopHours
	TimeRange = c.TimeRange
	RunTimeframes = c.RunTimeframes
	WatchJobs = c.WatchJobs
	if c.StratPerf == nil {
		c.StratPerf = &StratPerfConfig{}
	}
	c.StratPerf.Validate()
	StratPerf = c.StratPerf
	Pairs, _ = utils2.UniqueItems(c.Pairs)
	err := SetRunPolicy(true, c.RunPolicy...)
	if err != nil {
		return err
	}
	_, needCalc := GetStaticPairs()
	if needCalc && len(c.PairFilters) == 0 {
		return errs.NewMsg(core.ErrBadConfig, "`pairs` or `pairlists` is required")
	}
	if c.PairMgr == nil {
		c.PairMgr = &PairMgrConfig{}
	}
	PairMgr = c.PairMgr
	PairFilters = c.PairFilters
	Exchange = c.Exchange
	if Exchange == nil {
		Exchange = &ExchangeConfig{
			Name:  "binance",
			Items: make(map[string]map[string]interface{}),
		}
	}
	// 解析交易所代理配置，设置全局代理，后续所有banexg.NewHttpClient()自动继承
	if proxyUrl, proxyErr := GetExchangeProxy(Exchange.Name); proxyErr == nil {
		if proxyUrl == "" {
			// Explicitly no proxy: stops banexg from probing the system proxy again.
			_ = banexg.SetProxy("no")
		} else if setErr := banexg.SetProxy(proxyUrl); setErr != nil {
			return setErr
		}
	}
	err = initExgAccs(runtimeAccounts)
	if err != nil {
		return err
	}
	Pairs, err = ParsePairs(Pairs...)
	if err != nil {
		return err
	}
	Database = c.Database
	SpiderAddr = strings.ReplaceAll(c.SpiderAddr, "host.docker.internal", "127.0.0.1")
	if SpiderAddr == "" {
		SpiderAddr = "127.0.0.1:6789"
	}
	APIServer = c.APIServer
	RPCChannels = c.RPCChannels
	Mail = c.Mail
	if Mail == nil {
		Mail = &MailConfig{}
	}
	Webhook = c.Webhook
	return nil
}

// SetRunPolicy set run_policy and their indexs
func SetRunPolicy(index bool, items ...*RunPolicyConfig) *errs.Error {
	if err := validateTimeSeriesPolicies(items); err != nil {
		return err
	}
	if items == nil {
		items = make([]*RunPolicyConfig, 0)
	}
	nameCnts := make(map[string]int)
	var err *errs.Error
	var pairMap = make(map[string]string)
	for _, pol := range items {
		num, _ := nameCnts[pol.Name]
		if index {
			pol.Index = num
		}
		nameCnts[pol.Name] = num + 1
		if pol.TimeFrames != "" && len(pol.RunTimeframes) == 0 {
			pol.RunTimeframes = SplitTimeFrames(pol.TimeFrames)
		}
		if len(pol.Pairs) > 0 {
			pol.Pairs, err = ParsePairs(pol.Pairs...)
			if err != nil {
				return err
			}
		}
		if pol.Params == nil {
			pol.Params = make(map[string]float64)
		}
		if len(pol.PairParams) > 0 {
			for p := range pol.PairParams {
				pairMap[p] = ""
			}
		}
		pol.defs = make(map[string]*core.Param)
	}
	if len(pairMap) > 0 {
		olds := utils.KeysOfMap(pairMap)
		stdPairs, err := ParsePairs(olds...)
		if err != nil {
			return err
		}
		for i, p := range olds {
			pairMap[p] = stdPairs[i]
		}
		for _, pol := range items {
			pairParams := make(map[string]map[string]float64)
			for p, v := range pol.PairParams {
				pairParams[pairMap[p]] = v
			}
			pol.PairParams = pairParams
		}
	}
	RunPolicy = items
	return nil
}

// GetStaticPairs 合并pairs和run_policy.pairs返回，bool表示是否需要动态计算
func GetStaticPairs() ([]string, bool) {
	return Data.StaticPairs()
}

// StaticPairs returns this immutable configuration's explicit pair set and
// whether a policy still requires dynamic pair discovery.
func (c *Config) StaticPairs() ([]string, bool) {
	if c == nil {
		return nil, false
	}
	var res = make([]string, 0, len(c.Pairs))
	res = append(res, c.Pairs...)
	needCalc := false
	for _, p := range c.RunPolicy {
		if p == nil {
			needCalc = true
			continue
		}
		if len(p.Pairs) > 0 {
			res = append(res, p.Pairs...)
		} else {
			needCalc = true
		}
	}
	if len(c.Pairs) > 0 {
		needCalc = false
	}
	if len(res) == 0 {
		return nil, false
	}
	res, _ = utils2.UniqueItems(res)
	return res, needCalc
}

func GetAccLeverage(account string) float64 {
	acc, ok := Accounts[account]
	if ok && acc.Leverage > 0 {
		return acc.Leverage
	} else {
		return Leverage
	}
}

func initExgAccs(accs map[string]*AccountConfig) *errs.Error {
	Accounts = make(map[string]*AccountConfig)
	BakAccounts = make(map[string]*AccountConfig)
	if core.EnvReal {
		DefAcc = ""
	} else {
		DefAcc = "default"
	}
	for _, name := range slices.Sorted(maps.Keys(accs)) {
		val := accs[name]
		if val.NoTrade {
			BakAccounts[name] = val
		} else if !core.EnvReal {
			// Prefer an explicitly named default account, otherwise use the first name.
			if _, exists := Accounts[DefAcc]; !exists || name == DefAcc {
				Accounts[DefAcc] = val
			}
		} else {
			Accounts[name] = val
			if DefAcc == "" {
				// Production environment, the first record is the default account
				// 生产环境，第一个记录为默认账户
				DefAcc = name
			}
		}
	}
	if len(Accounts) == 0 {
		if core.EnvReal {
			return errs.NewMsg(core.ErrBadConfig, "no valid accounts for %s", Exchange.Name)
		}
		log.Warn("no account configured, use default", zap.String("exg", Exchange.Name))
		Accounts[DefAcc] = &AccountConfig{}
	}
	return nil
}

func StrictBacktest() bool {
	return core.BackTestMode && Data.BTStrict
}

// OrderedBacktest reports whether every set / map walk that can influence fills (symbol order within one bar,
// account / job / open-order / wallet-settle order, capital competition between symbols) must use a stable key
// order. It is on for EVERY backtest, independent of `bt_strict` (which additionally selects replay-coverage and
// legacy-wallet semantics): without it two identical runs could fill different orders (issue 111).
func OrderedBacktest() bool {
	return core.BackTestMode
}

// IsFrozenStaticPairs reports whether strict replay may use the submitted
// static universe without discovering market data or applying pair filters.
func IsFrozenStaticPairs(pairs []string) bool {
	return len(pairs) > 0 && len(PairFilters) == 0 &&
		(PairMgr == nil || !PairMgr.ForceFilters) &&
		StrictBacktest() && Data.BTNoKlineDownload
}

func StrictHistoricalReplay(coverage *HistoricalCoverageConfig) bool {
	return StrictBacktest() && Data.BTNoKlineDownload && coverage != nil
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

func GetStakeAmount(accName string) float64 {
	var amount float64
	acc, ok := Accounts[accName]
	// Prioritize using percentage to open orders
	// 优先使用百分比开单
	if ok && acc.StakePctAmt > 0 {
		amount = acc.StakePctAmt
	} else {
		amount = StakeAmount
	}
	// Multiply by the account multiplier
	// 乘以账户倍率
	if ok && acc.StakeRate > 0 {
		amount *= acc.StakeRate
	}
	// Check if the maximum amount is exceeded
	// 检查是否超出最大金额
	if ok && acc.MaxStakeAmt > 0 && acc.MaxStakeAmt < amount {
		amount = acc.MaxStakeAmt
	} else if MaxStakeAmt > 0 && MaxStakeAmt < amount {
		amount = MaxStakeAmt
	}
	return amount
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

func (c *Config) Clone() *Config {
	res := &Config{
		Name:                 c.Name,
		Env:                  c.Env,
		Leverage:             c.Leverage,
		LimitVolSecs:         c.LimitVolSecs,
		PutLimitSecs:         c.PutLimitSecs,
		AccountPullSecs:      c.AccountPullSecs,
		MarketType:           c.MarketType,
		ExtraMarkets:         slices.Clone(c.ExtraMarkets),
		ContractType:         c.ContractType,
		OdBookTtl:            c.OdBookTtl,
		StopEnterBars:        c.StopEnterBars,
		ConcurNum:            c.ConcurNum,
		OrderType:            c.OrderType,
		PreFire:              c.PreFire,
		MarginAddRate:        c.MarginAddRate,
		ChargeOnBomb:         c.ChargeOnBomb,
		TakeOverStrat:        c.TakeOverStrat,
		CloseOnStuck:         c.CloseOnStuck,
		StakeAmount:          c.StakeAmount,
		StakePct:             c.StakePct,
		MaxStakeAmt:          c.MaxStakeAmt,
		OpenVolRate:          c.OpenVolRate,
		MinOpenRate:          c.MinOpenRate,
		LowCostAction:        c.LowCostAction,
		BTNetCost:            c.BTNetCost,
		BTLegacyIntrabar:     c.BTLegacyIntrabar,
		BTLegacyOrderMetrics: c.BTLegacyOrderMetrics,
		BTLegacyWallet:       c.BTLegacyWallet,
		BTNoKlineDownload:    c.BTNoKlineDownload,
		BTSlippageBps:         c.BTSlippageBps,
		BTFundingApr:          c.BTFundingApr,
		BTLegacyApproxFunding: c.BTLegacyApproxFunding,
		BTGapBars:             c.BTGapBars,
		BTBarOrderSeed:       c.BTBarOrderSeed,
		BTGapMinHours:        c.BTGapMinHours,
		BTDelistPenaltyBps:   c.BTDelistPenaltyBps,
		BTFreshEquity:        cloneBoolPtr(c.BTFreshEquity),
		BTStrict:             c.BTStrict,
		BTRecordSignals:      c.BTRecordSignals,
		HistoricalCoverage:   c.HistoricalCoverage.Clone(),
		RelaySimUnFinish:     c.RelaySimUnFinish,
		NTPLangCode:          c.NTPLangCode,
		ShowLangCode:         c.ShowLangCode,
		DisplayTimezone:       c.DisplayTimezone,
		OrderBarMax:          c.OrderBarMax,
		MaxOpenOrders:        c.MaxOpenOrders,
		MaxSimulOpen:         c.MaxSimulOpen,
		WalletAmounts:        c.WalletAmounts,
		DrawBalanceOver:      c.DrawBalanceOver,
		StakeCurrency:        c.StakeCurrency,
		FatalStop:            c.FatalStop,
		FatalStopHours:       c.FatalStopHours,
		TimeRangeRaw:         c.TimeRangeRaw,
		TimeStart:            c.TimeStart,
		TimeEnd:              c.TimeEnd,
		TimeRange:            c.TimeRange,
		TimeFrames:           c.TimeFrames,
		RunTimeframes:        c.RunTimeframes,
		KlineSource:          c.KlineSource,
		WatchJobs:            c.WatchJobs,
		RunPolicy:            c.RunPolicy,
		StratPerf:            c.StratPerf,
		Pairs:                c.Pairs,
		PairMgr:              c.PairMgr,
		PairFilters:          c.PairFilters,
		SpiderAddr:           c.SpiderAddr,
		Webhook:              c.Webhook,
		Accounts:             c.Accounts,
		Exchange:             c.Exchange,
		SignalPush:           c.SignalPush.Clone(),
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
		res.LLMModels = make(map[string]*llm.LLMModelConfig, len(c.LLMModels))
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
exchange.account_*.*.(api_key|api_secret)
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
			account.Exchanges = nil
			account.APIServer = nil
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

func DumpYaml(desensitize bool) ([]byte, *errs.Error) {
	c := &Data
	if desensitize {
		c = c.Desensitize()
	}
	data, err := c.DumpYaml()
	if err != nil {
		return nil, err
	}
	return data, nil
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
	res.RunTimeframes = slices.Clone(c.RunTimeframes)
	res.Pairs = slices.Clone(c.Pairs)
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
		if account.Exchanges != nil {
			item.Exchanges = make(map[string]*ExgApiSecrets, len(account.Exchanges))
			for exchange, secrets := range account.Exchanges {
				if secrets == nil {
					item.Exchanges[exchange] = nil
					continue
				}
				secretCopy := &ExgApiSecrets{}
				if secrets.Prod != nil {
					prod := *secrets.Prod
					secretCopy.Prod = &prod
				}
				if secrets.Test != nil {
					test := *secrets.Test
					secretCopy.Test = &test
				}
				item.Exchanges[exchange] = secretCopy
			}
		}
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

func (c *RunPolicyConfig) PairDup(pair string) (*RunPolicyConfig, bool) {
	params, _ := c.PairParams[pair]
	isDiff := true
	if len(params) == 0 {
		params = c.Params
		isDiff = false
	}
	res := c.Clone()
	res.Params = params
	return res, isDiff
}

// GetApiSecretFor selects credentials using the supplied exchange and
// environment. Explicit Runtime construction must use this method so it does
// not depend on the process-wide config.Exchange or core.RunEnv values.
func (a *AccountConfig) GetApiSecretFor(exchangeName, env string) *ApiSecretConfig {
	if a == nil || len(a.Exchanges) == 0 {
		return &ApiSecretConfig{}
	}
	cfg, _ := a.Exchanges[exchangeName]
	if cfg != nil {
		if env != core.RunEnvTest && cfg.Prod != nil {
			return cfg.Prod
		} else if env == core.RunEnvTest && cfg.Test != nil {
			return cfg.Test
		}
	}
	return &ApiSecretConfig{}
}

// GetApiSecret is the legacy facade. New Runtime code should pass its own
// exchange and environment to GetApiSecretFor instead.
func (a *AccountConfig) GetApiSecret() *ApiSecretConfig {
	exchangeName := ""
	if Exchange != nil {
		exchangeName = Exchange.Name
	}
	return a.GetApiSecretFor(exchangeName, core.RunEnv)
}

// LoadPerfsWithCoreState loads persisted strategy performance into the
// supplied runtime state. Passing a non-nil state and configuration keeps an
// explicit run independent from the process-wide performance facade; nil
// state retains the legacy behavior.
func LoadPerfsWithCoreState(inDir string, state *core.State, perfCfg *StratPerfConfig) {
	if perfCfg == nil || !perfCfg.Enable {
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
	if state != nil {
		state.WithPerformance(func(jobPerfs map[string]*core.JobPerf, stratPerfSta map[string]*core.PerfSta) {
			for key, sta := range loadedSta {
				stratPerfSta[key] = sta
			}
			for key, perf := range loadedPerfs {
				jobPerfs[key] = perf
			}
		})
	} else {
		core.WithLegacyPerformance(func(jobPerfs map[string]*core.JobPerf, stratPerfSta map[string]*core.PerfSta) {
			for key, sta := range loadedSta {
				stratPerfSta[key] = sta
			}
			for key, perf := range loadedPerfs {
				jobPerfs[key] = perf
			}
		})
	}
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
	var err2 *errs.Error
	for _, c := range cfg.Klines {
		c.Symbols, err2 = ParsePairs(c.Symbols...)
		if err2 != nil {
			return nil, err2
		}
	}
	for _, c := range cfg.AdjFactors {
		c.Symbols, err2 = ParsePairs(c.Symbols...)
		if err2 != nil {
			return nil, err2
		}
	}
	return &cfg, nil
}

func (tr *TimeTuple) Clone() *TimeTuple {
	return &TimeTuple{
		StartMS: tr.StartMS,
		EndMS:   tr.EndMS,
	}
}

func GetApiUsers() []*UserConfig {
	res := make([]*UserConfig, 0)
	for name, acc := range Accounts {
		if acc == nil || acc.APIServer == nil || acc.NoTrade {
			continue
		}
		res = append(res, &UserConfig{
			Username:     name,
			Password:     acc.APIServer.Pwd,
			PasswordHash: acc.APIServer.PasswordHash,
			AccRoles: map[string]string{
				name: acc.APIServer.Role,
			},
		})
	}
	if APIServer == nil {
		return res
	}
	return append(res, APIServer.Users...)
}

/*
MergeAccounts 合并当前多个账户为1个，返回合并前的账户。
用于实盘时单账户回测
*/
func MergeAccounts() map[string]*AccountConfig {
	if len(Accounts) <= 1 {
		return Accounts
	}
	acc := Accounts[DefAcc]
	merge := &AccountConfig{
		NoTrade:       acc.NoTrade,
		MaxPair:       acc.MaxPair,
		MaxOpenOrders: acc.MaxOpenOrders,
		RPCChannels:   acc.RPCChannels,
		APIServer:     acc.APIServer,
		Exchanges:     acc.Exchanges,
	}
	if merge.MaxPair > 0 || merge.MaxOpenOrders > 0 {
		// 限制品种数量，查找允许的最大数量
		for _, a := range Accounts {
			if a.NoTrade {
				continue
			}
			if merge.MaxPair > 0 && a.MaxPair > merge.MaxPair {
				merge.MaxPair = a.MaxPair
			}
			if merge.MaxOpenOrders > 0 && a.MaxOpenOrders > merge.MaxOpenOrders {
				merge.MaxOpenOrders = a.MaxOpenOrders
			}
		}
	}
	bakAccs := Accounts
	Accounts = map[string]*AccountConfig{
		DefAcc: merge,
	}
	return bakAccs
}

func ReadLangFile(lang, name string) (string, error) {
	return ReadLangFileFrom(GetDataDir(), lang, name)
}

func ReadLangFileFrom(resDir, lang, name string) (string, error) {
	path := filepath.Join(resDir, lang, name)
	if !utils2.Exists(path) {
		path2 := filepath.Join(resDir, "en-US", name)
		if !utils2.Exists(path2) {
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

func GetLangMsg(code, defVal string) string {
	return GetLangMsgBy(ShowLangCode, code, defVal)
}

func GetLangMsgBy(lang, code, defVal string) string {
	if lang == "" {
		lang = ShowLangCode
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

// ParsePairs parse short pairs to standard pair format
func ParsePairs(pairs ...string) ([]string, *errs.Error) {
	exchangeName := core.ExgName
	if Exchange != nil && Exchange.Name != "" {
		exchangeName = Exchange.Name
	}
	return parsePairs(exchangeName, core.Market, StakeCurrency, pairs...)
}

func parsePairs(exchangeName, market string, stakeCurrency []string, pairs ...string) ([]string, *errs.Error) {
	if ExchangeUsesOpaqueSymbols(exchangeName) {
		return slices.Clone(pairs), nil
	}
	quote := ""
	if len(stakeCurrency) > 0 {
		quote = stakeCurrency[0]
	}
	var result = make([]string, 0, len(pairs))
	for _, p := range pairs {
		if strings.Contains(p, "/") {
			result = append(result, p)
			continue
		} else if quote == "" {
			return nil, errs.NewMsg(core.ErrBadConfig, "`stake_currency` is required")
		}
		if market == banexg.MarketSpot {
			result = append(result, fmt.Sprintf("%s/%s", p, quote))
		} else if market == banexg.MarketLinear {
			result = append(result, fmt.Sprintf("%s/%s:%s", p, quote, quote))
		} else if market == banexg.MarketInverse {
			result = append(result, fmt.Sprintf("%s/%s:%s", p, quote, p))
		} else {
			return nil, errs.NewMsg(core.ErrBadConfig, "short pair `%s` is only supported for spot/linear/inverse market, current market: %s", p, market)
		}
	}
	return result, nil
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
