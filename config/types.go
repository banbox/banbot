package config

import (
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// DefAcc is the account key of runs without real accounts (backtests, dry runs).
// 非实盘交易时账户的默认 key（回测、模拟交易）
const DefAcc = "default"

// DataDir and stratDir cache the process directories resolved from the command line or the BanDataDir /
// BanStratDir environment variables. They are the only package-level values of this package: every other
// setting lives in a Config owned by a Snapshot.
var (
	DataDir  string
	stratDir string
)

const (
	MinPairCronGapMS = 1800000 // 交易对刷新最小间隔半小时
)

var (
	noExtends = map[string]bool{
		"run_policy":          true,
		"wallet_amounts":      true,
		"fatal_stop":          true,
		"watch_jobs":          true,
		"historical_coverage": true,
	}
)

// Config Is the root configuration structure 是根配置结构体
type Config struct {
	Name                  string                            `yaml:"name,omitempty" mapstructure:"name"`
	Env                   string                            `yaml:"env,omitempty" mapstructure:"env"`
	Leverage              float64                           `yaml:"leverage,omitempty" mapstructure:"leverage"`
	MarginMode            string                            `yaml:"margin_mode,omitempty" mapstructure:"margin_mode"` // cross (default) | isolated; accounts.<n>.margin_mode and markets.<m>.margin_mode override it
	LimitVolSecs          int                               `yaml:"limit_vol_secs,omitempty" mapstructure:"limit_vol_secs"`
	PutLimitSecs          int                               `yaml:"put_limit_secs,omitempty" mapstructure:"put_limit_secs"`
	AccountPullSecs       int                               `yaml:"account_pull_secs,omitempty" mapstructure:"account_pull_secs"`
	Markets               map[string]*MarketConfig          `yaml:"markets,omitempty" mapstructure:"markets"`
	Venues                map[string]map[string]interface{} `yaml:"venues,omitempty" mapstructure:"venues"`
	BaseCurrency          string                            `yaml:"base_currency,omitempty" mapstructure:"base_currency"`
	PeggedCurrencies      []string                          `yaml:"pegged_currencies,omitempty" mapstructure:"pegged_currencies"` // tokens priced 1:1 with base_currency (e.g. a stablecoin); only base_currency is par otherwise
	OdBookTtl             int64                             `yaml:"odbook_ttl,omitempty" mapstructure:"odbook_ttl"`
	StopEnterBars         int                               `yaml:"stop_enter_bars,omitempty" mapstructure:"stop_enter_bars"`
	ConcurNum             int                               `yaml:"concur_num,omitempty" mapstructure:"concur_num"`
	OrderType             string                            `yaml:"order_type,omitempty" mapstructure:"order_type"`
	PreFire               float64                           `yaml:"prefire,omitempty" mapstructure:"prefire"`
	MarginAddRate         float64                           `yaml:"margin_add_rate,omitempty" mapstructure:"margin_add_rate"`
	ChargeOnBomb          bool                              `yaml:"charge_on_bomb,omitempty" mapstructure:"charge_on_bomb"`
	TakeOverStrat         string                            `yaml:"take_over_strat,omitempty" mapstructure:"take_over_strat"`
	CloseOnStuck          int                               `yaml:"close_on_stuck,omitempty" mapstructure:"close_on_stuck"`
	StakeAmount           float64                           `yaml:"stake_amount,omitempty" mapstructure:"stake_amount"`
	StakePct              float64                           `yaml:"stake_pct,omitempty" mapstructure:"stake_pct"`
	MaxStakeAmt           float64                           `yaml:"max_stake_amt,omitempty" mapstructure:"max_stake_amt"`
	OpenVolRate           float64                           `yaml:"open_vol_rate,omitempty" mapstructure:"open_vol_rate"`
	MinOpenRate           float64                           `yaml:"min_open_rate,omitempty" mapstructure:"min_open_rate"`
	BTNetCost             float64                           `yaml:"bt_net_cost,omitempty" mapstructure:"bt_net_cost"`
	BTLegacyIntrabar      bool                              `yaml:"bt_legacy_intrabar,omitempty" mapstructure:"bt_legacy_intrabar"`
	BTLegacyOrderMetrics  bool                              `yaml:"bt_legacy_order_metrics,omitempty" mapstructure:"bt_legacy_order_metrics"`
	BTLegacyWallet        bool                              `yaml:"bt_legacy_wallet_price,omitempty" mapstructure:"bt_legacy_wallet_price"`
	BTNoKlineDownload     bool                              `yaml:"bt_no_kline_download,omitempty" mapstructure:"bt_no_kline_download"`
	BTStrict              bool                              `yaml:"bt_strict,omitempty" mapstructure:"bt_strict"`
	BTRecordSignals       bool                              `yaml:"bt_record_signals,omitempty" mapstructure:"bt_record_signals"`
	BTSlippageBps         float64                           `yaml:"bt_slippage_bps,omitempty" mapstructure:"bt_slippage_bps"`                   // 053: one-sided adverse slippage (bp) on market/stop fills in backtests, 0=off
	BTFundingApr          float64                           `yaml:"bt_funding_apr,omitempty" mapstructure:"bt_funding_apr"`                     // 055/level 15: bilateral symmetric approximate funding rate for linear contract positions in backtests, percent per year (10 = +10%/y: longs pay, shorts receive; inverse skipped); 0=off
	BTLegacyApproxFunding bool                              `yaml:"bt_legacy_approx_funding,omitempty" mapstructure:"bt_legacy_approx_funding"` // level 15: true restores pre-level-15 unilateral long-only bt_funding_apr charging (shorts neither pay nor receive)
	BTBarOrderSeed        uint64                            `yaml:"bt_bar_order_seed,omitempty" mapstructure:"bt_bar_order_seed"`               // 112: salt of the neutral per-bar symbol priority hash(bar time, symbol, seed) used by every backtest when several symbols are due on the same bar (default 0)
	BTGapBars             int                               `yaml:"bt_gap_bars,omitempty" mapstructure:"bt_gap_bars"`                           // backtest data-gap guard: >N missing bars between two bars of a symbol force-closes its open orders at the last known price (0=off)
	BTDelistPenaltyBps    float64                           `yaml:"bt_delist_penalty_bps,omitempty" mapstructure:"bt_delist_penalty_bps"`       // 071: extra adverse bp on a delist exit (data never resumes), on top of bt_slippage_bps; 0=off
	BTFreshEquity         *bool                             `yaml:"bt_fresh_equity,omitempty" mapstructure:"bt_fresh_equity"`                   // 162/12: the logged equity curve (plots, daily equity, drawdown, Ulcer) and the bankruptcy check sum the open orders' profit now instead of the wallet's cached UnrealizedPOL (which keeps orders closed after its last refresh). Default on (nil=true); false only reproduces the pre-level-12 curve metrics for comparison
	BTGapMinHours         float64                           `yaml:"bt_gap_min_hours,omitempty" mapstructure:"bt_gap_min_hours"`                 // the hole must also exceed this many hours (default 48)
	BTRulesBeforeFirst    string                            `yaml:"bt_rules_before_first,omitempty" mapstructure:"bt_rules_before_first"`       // level 18: what a backtest applies at times before the earliest stored rule version of an instrument: relaxed (default; tick/lot rounding stay, min_qty/min_notional refusals are dropped or lowered to the floors below) or earliest (the oldest stored version as it is)
	BTRulesFloorNotional  float64                           `yaml:"bt_rules_floor_notional,omitempty" mapstructure:"bt_rules_floor_notional"`   // level 18: relaxed only: minimum order value (quote currency) applied before the first version, never above the version's own minimum; 0 = none
	BTRulesFloorQty       float64                           `yaml:"bt_rules_floor_qty,omitempty" mapstructure:"bt_rules_floor_qty"`             // level 18: relaxed only: minimum order quantity applied before the first version, never above the version's own minimum; 0 = none
	HistoricalCoverage    *HistoricalCoverageConfig         `yaml:"historical_coverage,omitempty" mapstructure:"historical_coverage"`
	RelaySimUnFinish      bool                              `yaml:"relay_sim_unfinish,omitempty" mapstructure:"relay_sim_unfinish"`
	NTPLangCode           string                            `yaml:"ntp_lang_code,omitempty" mapstructure:"ntp_lang_code"`
	ShowLangCode          string                            `yaml:"show_lang_code,omitempty" mapstructure:"show_lang_code"`
	DisplayTimezone       string                            `yaml:"display_timezone,omitempty" mapstructure:"display_timezone"`
	BTInLive              *BtInLiveConfig                   `yaml:"bt_in_live,omitempty" mapstructure:"bt_in_live"`
	OrderBarMax           int                               `yaml:"order_bar_max,omitempty" mapstructure:"order_bar_max"`
	MaxOpenOrders         int                               `yaml:"max_open_orders,omitempty" mapstructure:"max_open_orders"`
	MaxSimulOpen          int                               `yaml:"max_simul_open,omitempty" mapstructure:"max_simul_open"`
	OrderGuard            *OrderGuardConfig                 `yaml:"order_guard,omitempty" mapstructure:"order_guard"`
	WalletAmounts         map[string]float64                `yaml:"wallet_amounts,omitempty" mapstructure:"wallet_amounts"`
	// FxRates are fixed currency conversion rates, "FROM/TO": rate (1 FROM = rate TO), for pairs no stored price
	// series covers (e.g. a peg). A pair with neither a fixed rate nor a price is unavailable, never assumed.
	FxRates         map[string]float64                `yaml:"fx_rates,omitempty" mapstructure:"fx_rates"`
	DrawBalanceOver float64                           `yaml:"draw_balance_over,omitempty" mapstructure:"draw_balance_over"`
	FatalStop       map[string]float64                `yaml:"fatal_stop,omitempty" mapstructure:"fatal_stop"`
	FatalStopHours  int                               `yaml:"fatal_stop_hours,omitempty" mapstructure:"fatal_stop_hours"`
	TimeRangeRaw    string                            `yaml:"timerange,omitempty" mapstructure:"timerange"`
	TimeStart       string                            `yaml:"time_start,omitempty" mapstructure:"time_start"`
	TimeEnd         string                            `yaml:"time_end,omitempty" mapstructure:"time_end"`
	TimeRange       *TimeTuple                        `yaml:"-" json:"-" mapstructure:"-"`
	TimeFrames      string                            `yaml:"timeframes" mapstructure:"timeframes"`
	RunTimeframes   []string                          `yaml:"run_timeframes,omitempty,flow" mapstructure:"run_timeframes"`
	KlineSource     string                            `yaml:"kline_source,omitempty" mapstructure:"kline_source"`
	WatchJobs       map[string][]string               `yaml:"watch_jobs,omitempty" mapstructure:"watch_jobs"`
	RunPolicy       []*RunPolicyConfig                `yaml:"run_policy,omitempty" mapstructure:"run_policy"`
	StratPerf       *StratPerfConfig                  `yaml:"strat_perf,omitempty" mapstructure:"strat_perf"`
	Pairs           []string                          `yaml:"pairs,omitempty,flow" mapstructure:"pairs"`
	PairMgr         *PairMgrConfig                    `yaml:"pairmgr,omitempty" mapstructure:"pairmgr"`
	PairFilters     []*CommonPairFilter               `yaml:"pairlists,omitempty" mapstructure:"pairlists"`
	Accounts        map[string]*AccountConfig         `yaml:"accounts,omitempty" mapstructure:"accounts,omitempty"`
	Database        *DatabaseConfig                   `yaml:"database,omitempty" mapstructure:"database"`
	SpiderAddr      string                            `yaml:"spider_addr,omitempty" mapstructure:"spider_addr"`
	APIServer       *APIServerConfig                  `yaml:"api_server,omitempty" mapstructure:"api_server"`
	RPCChannels     map[string]map[string]interface{} `yaml:"rpc_channels,omitempty" mapstructure:"rpc_channels"`
	Mail            *MailConfig                       `yaml:"mail,omitempty" mapstructure:"mail"`
	Webhook         map[string]map[string]string      `yaml:"webhook,omitempty" mapstructure:"webhook"`
	SignalPush      *SignalPushConfig                 `yaml:"signal_push,omitempty" mapstructure:"signal_push"`
	LLMModels       map[string]*LLMModelConfig        `yaml:"llm_models" mapstructure:"llm_models"`
}

// OrderGuardConfig is the live order-submission safety policy of every execution account (see
// doc/project/06_execution.md "Order submission failure policy"). Zero fields take the defaults.
type OrderGuardConfig struct {
	MaxOrders           int `yaml:"max_orders,omitempty" mapstructure:"max_orders"`                       // orders sent per account within window_secs before the account halts (default 300; negative disables)
	WindowSecs          int `yaml:"window_secs,omitempty" mapstructure:"window_secs"`                     // sliding window of the rate guard (default 60)
	ThrottleAttempts    int `yaml:"throttle_attempts,omitempty" mapstructure:"throttle_attempts"`         // sends of an order the venue answers with a rate limit, the first included (default 4)
	ThrottleBaseMS      int `yaml:"throttle_base_ms,omitempty" mapstructure:"throttle_base_ms"`           // first backoff, doubled per attempt, with jitter (default 250)
	ThrottleCapMS       int `yaml:"throttle_cap_ms,omitempty" mapstructure:"throttle_cap_ms"`             // largest single backoff (default 4000)
	ThrottleTotalMS     int `yaml:"throttle_total_ms,omitempty" mapstructure:"throttle_total_ms"`         // largest total backoff time per order (default 10000)
	ProtectionRetrySecs int `yaml:"protection_retry_secs,omitempty" mapstructure:"protection_retry_secs"` // hold before a refused stop-loss/take-profit exit fires again (default 60)
	ProtectionAttempts  int `yaml:"protection_attempts,omitempty" mapstructure:"protection_attempts"`     // sends of a stop-loss/take-profit exit before it is given up (default 3)
	UnknownDeadlineSecs int `yaml:"unknown_deadline_secs,omitempty" mapstructure:"unknown_deadline_secs"` // an order whose outcome stays unknown this long is reported as a typed failure (default 900)
}

// The strategy to run, multiple strategies can be run at the same time 运行的策略，可以多个策略同时运行
type RunPolicyConfig struct {
	Name          string                        `yaml:"name" mapstructure:"name"`
	Markets       []string                      `yaml:"markets,omitempty,flow" mapstructure:"markets"` // market labels this policy runs on; empty = every market
	Filters       []*CommonPairFilter           `yaml:"filters,omitempty" mapstructure:"filters"`
	Universe      *UniverseConfig               `yaml:"universe,omitempty" mapstructure:"universe"` // overrides the universe of the policy's markets
	TimeFrames    string                        `yaml:"timeframes" mapstructure:"timeframes"`
	RunTimeframes []string                      `yaml:"run_timeframes,omitempty,flow" mapstructure:"run_timeframes"`
	RefineTF      interface{}                   `yaml:"refine_tf" mapstructure:"refine_tf"`
	MaxPair       int                           `yaml:"max_pair,omitempty" mapstructure:"max_pair"`
	MaxOpen       int                           `yaml:"max_open,omitempty" mapstructure:"max_open"`
	MaxSimulOpen  int                           `yaml:"max_simul_open,omitempty" mapstructure:"max_simul_open"`
	OrderBarMax   int                           `yaml:"order_bar_max,omitempty" mapstructure:"order_bar_max"`
	MinTfScore    *float64                      `yaml:"min_tf_score,omitempty" mapstructure:"min_tf_score"` // overrides TradeStrat.MinTfScore; 0 keeps every scored pair
	StakeRate     float64                       `yaml:"stake_rate,omitempty" mapstructure:"stake_rate"`
	Dirt          string                        `yaml:"dirt,omitempty" mapstructure:"dirt"`
	StopLoss      interface{}                   `yaml:"stop_loss,omitempty" mapstructure:"stop_loss"`
	StratPerf     *StratPerfConfig              `yaml:"strat_perf,omitempty" mapstructure:"strat_perf"`
	Pairs         []string                      `yaml:"pairs,omitempty,flow" mapstructure:"pairs"`
	Roll          string                        `yaml:"roll,omitempty" mapstructure:"roll"` // position policy at a contract roll: auto (default) / manual / close_only
	Params        map[string]float64            `yaml:"params,omitempty" mapstructure:"params"`
	PairParams    map[string]map[string]float64 `yaml:"pair_params,omitempty" mapstructure:"pair_params"`
	More          map[string]interface{}        `yaml:",inline" mapstructure:",remain"`
	defs          map[string]*core.Param
	Score         float64 `yaml:"-" mapstructure:"-"`
	Index         int     `yaml:"-" mapstructure:"-"` // index in run_policy array
}

// BadParamError represents a strategy parameter constraint violation raised via
// RunPolicyConfig.Require or RunPolicyConfig.Requiref.
type BadParamError struct {
	Policy  string
	Message string
	Err     *errs.Error
}

type BtInLiveConfig struct {
	Cron   string   `yaml:"cron" mapstructure:"cron"`
	Acount string   `yaml:"account" mapstructure:"account"`
	MailTo []string `yaml:"mail_to" mapstructure:"mail_to"`
}

// SignalPushConfig pushes filled live order legs to a bansite signal (copy trading).
// SignalPushConfig 把实盘订单成交腿推送到bansite信号（用于跟单）
type SignalPushConfig struct {
	Enable       bool     `yaml:"enable" mapstructure:"enable"`
	Addr         string   `yaml:"addr,omitempty" mapstructure:"addr"`                     // BanConn address, default www.banbot.site:6788
	Secret       string   `yaml:"secret,omitempty" mapstructure:"secret"`                 // signal secret issued by bansite
	Accounts     []string `yaml:"accounts,omitempty,flow" mapstructure:"accounts"`        // only push these accounts, empty=all
	Strategies   []string `yaml:"strategies,omitempty,flow" mapstructure:"strategies"`    // only push these strategies, empty=all
	MaxDelaySecs int32    `yaml:"max_delay_secs,omitempty" mapstructure:"max_delay_secs"` // default max follow delay, 0=use the signal default on bansite
}

type StratPerfConfig struct {
	Enable    bool    `yaml:"enable" mapstructure:"enable"`
	MinOdNum  int     `yaml:"min_od_num,omitempty" mapstructure:"min_od_num"`
	MaxOdNum  int     `yaml:"max_od_num,omitempty" mapstructure:"max_od_num"`
	MinJobNum int     `yaml:"min_job_num,omitempty" mapstructure:"min_job_num"`
	MidWeight float64 `yaml:"mid_weight,omitempty" mapstructure:"mid_weight"`
	BadWeight float64 `yaml:"bad_weight,omitempty" mapstructure:"bad_weight"`
}

type DatabaseConfig struct {
	Url            string  `yaml:"url,omitempty" mapstructure:"url"`
	Retention      string  `yaml:"retention,omitempty" mapstructure:"retention"`
	MaxPoolSize    int     `yaml:"max_pool_size,omitempty" mapstructure:"max_pool_size"`
	AutoCreate     bool    `yaml:"auto_create" mapstructure:"auto_create"`
	DbType         string  `yaml:"db_type,omitempty" mapstructure:"db_type"`                   // "questdb" or "timescale"; auto-detected when empty
	SIDRegistryURL string  `yaml:"sid_registry_url,omitempty" mapstructure:"sid_registry_url"` // PostgreSQL registry for QuestDB multi-writer SID allocation
	QdbMemPct      float64 `yaml:"qdb_mem_pct,omitempty" mapstructure:"qdb_mem_pct"`           // QuestDB memory usage ratio (0~1), default 0.3
	QdbMaxMemMB    int     `yaml:"qdb_max_mem_mb,omitempty" mapstructure:"qdb_max_mem_mb"`     // QuestDB max memory in MB, default 16384
	IlpAddr        string  `yaml:"ilp_addr,omitempty" mapstructure:"ilp_addr"`                 // QuestDB HTTP endpoint for ILP bulk writes: host:port or http(s)://host:port; default <url host>:9000; "off" disables ILP
}

type APIServerConfig struct {
	Enable                       bool            `yaml:"enable" mapstructure:"enable"`                           // Whether to enable 是否启用
	BindIPAddr                   string          `yaml:"bind_ip" mapstructure:"bind_ip"`                         // Binding address, 0.0.0.0 means exposed to the public network 绑定地址，0.0.0.0表示暴露到公网
	Port                         int             `yaml:"port" mapstructure:"port"`                               // LOCAL LISTENING PORT 本地监听端口
	Verbosity                    string          `yaml:"verbosity" mapstructure:"verbosity"`                     // Detail level 详细程度
	JWTSecretKey                 string          `yaml:"jwt_secret_key,omitempty" mapstructure:"jwt_secret_key"` // Key used for password encryption 用于密码加密的密钥
	CORSOrigins                  []string        `yaml:"CORS_origins,flow" mapstructure:"CORS_origins"`          // When accessing banweb, you need to add the address of banweb here to allow access. banweb访问时，要这里添加banweb的地址放行
	Users                        []*UserConfig   `yaml:"users" mapstructure:"users"`                             // Login user 登录用户
	MCP                          LiveMCPConfig   `yaml:"mcp,omitempty" mapstructure:"mcp"`
	EnforceLegacyWriteRoles      bool            `yaml:"enforce_legacy_write_roles,omitempty" mapstructure:"enforce_legacy_write_roles"`
	AllowUnauthenticatedChartAPI bool            `yaml:"allow_unauthenticated_chart_api,omitempty" mapstructure:"allow_unauthenticated_chart_api"`
	Turnstile                    TurnstileConfig `yaml:"turnstile,omitempty" mapstructure:"turnstile"`
	// PowCaptcha is the built-in proof-of-work login captcha (no registration, no third-party service); mutually exclusive with Turnstile.
	// 内置工作量证明登录验证码（无需注册、无第三方依赖），与 Turnstile 互斥。
	PowCaptcha PowCaptchaConfig `yaml:"pow_captcha,omitempty" mapstructure:"pow_captcha"`
	// TrustedProxyHeader names the request header that carries the real client IP when a trusted reverse proxy
	// (Cloudflare: CF-Connecting-IP, nginx: X-Forwarded-For) sits in front. Empty trusts no header.
	// 可信反向代理传递真实客户端IP的请求头；为空表示不信任任何头。仅在确有可信代理时配置，否则客户端可伪造IP绕过限流。
	TrustedProxyHeader string `yaml:"trusted_proxy_header,omitempty" mapstructure:"trusted_proxy_header"`
	// LoginGuard tunes login brute-force protection; zero values use safe defaults.
	// 登录防暴力破解参数，零值使用安全默认值。
	LoginGuard LoginGuardConfig `yaml:"login_guard,omitempty" mapstructure:"login_guard"`
}

// LoginGuardConfig tunes the in-process login rate limiter and exponential lockout.
type LoginGuardConfig struct {
	MaxFailures    int `yaml:"max_failures,omitempty" mapstructure:"max_failures"`           // failures within the window before lockout, default 5
	WindowSeconds  int `yaml:"window_seconds,omitempty" mapstructure:"window_seconds"`       // failure counting window, default 900
	LockSeconds    int `yaml:"lock_seconds,omitempty" mapstructure:"lock_seconds"`           // first lock duration, doubles each time, default 30
	MaxLockSeconds int `yaml:"max_lock_seconds,omitempty" mapstructure:"max_lock_seconds"`   // lock duration cap, default 3600
	GlobalPerMin   int `yaml:"global_per_minute,omitempty" mapstructure:"global_per_minute"` // site-wide login attempts per minute, default 120
}

// PowCaptchaConfig tunes the built-in proof-of-work login captcha; zero values use defaults.
type PowCaptchaConfig struct {
	Enable             bool `yaml:"enable" mapstructure:"enable"`
	MaxNumber          int  `yaml:"max_number,omitempty" mapstructure:"max_number"`                     // base difficulty: client tries 0..max_number, default 300000, range [1000, 5000000]
	TTLSeconds         int  `yaml:"ttl_seconds,omitempty" mapstructure:"ttl_seconds"`                   // challenge validity, default 120, range [30, 600]
	ChallengePerMinute int  `yaml:"challenge_per_minute,omitempty" mapstructure:"challenge_per_minute"` // challenges issued per client IP per minute, default 30
}

// TurnstileConfig enables Cloudflare Turnstile (free CAPTCHA) on the login endpoint.
// 在登录接口启用 Cloudflare Turnstile（免费验证码）。
type TurnstileConfig struct {
	Enable    bool   `yaml:"enable" mapstructure:"enable"`
	SiteKey   string `yaml:"site_key,omitempty" mapstructure:"site_key"`     // public key rendered in the login page 登录页使用的公开站点密钥
	SecretKey string `yaml:"secret_key,omitempty" mapstructure:"secret_key"` // server-side secret used to verify tokens 服务端校验用的密钥
	SecretEnv string `yaml:"secret_env,omitempty" mapstructure:"secret_env"` // environment variable holding the secret, preferred over secret_key 存放密钥的环境变量名，优先于 secret_key
}

type LiveMCPConfig struct {
	Enable bool   `yaml:"enable" mapstructure:"enable"`
	Level  string `yaml:"level,omitempty" mapstructure:"level"`
	// AllowRealAccount lets approvals operate a real (non dry_run) account. Default false. It only takes effect when
	// approvals.enable, api_server.enforce_legacy_write_roles and a single tradable account are all satisfied, and every
	// rule carries the hard limits checked by LiveMCPApprovalRule.ValidateReal.
	// 允许审批流操作真实账户，默认关闭；还需 approvals.enable、enforce_legacy_write_roles、单账户同时满足。
	AllowRealAccount bool                  `yaml:"allow_real_account,omitempty" mapstructure:"allow_real_account"`
	Approvals        LiveMCPApprovalConfig `yaml:"approvals,omitempty" mapstructure:"approvals"`
	GatewayRead      *GatewayReadConfig    `yaml:"gateway_read,omitempty" mapstructure:"gateway_read"`
	GatewayLink      *GatewayLinkConfig    `yaml:"gateway_link,omitempty" mapstructure:"gateway_link"`
}

type LiveMCPApprovalConfig struct {
	Enable  bool                  `yaml:"enable" mapstructure:"enable"`
	Blocked bool                  `yaml:"blocked,omitempty" mapstructure:"blocked"`
	Node    string                `yaml:"node" mapstructure:"node"`
	Rules   []LiveMCPApprovalRule `yaml:"rules" mapstructure:"rules"`
	// SlippageBuffer is added to estimated notionals (price * (1+buffer)). 0 means none on dry_run and 0.005 on real accounts.
	SlippageBuffer float64 `yaml:"slippage_buffer,omitempty" mapstructure:"slippage_buffer"`
	// MaxConsecutiveFailures trips the kill switch after N failed/unknown dispatches in a row. 0 means 3 on real accounts and off on dry_run.
	MaxConsecutiveFailures int `yaml:"max_consecutive_failures,omitempty" mapstructure:"max_consecutive_failures"`
}

type LiveMCPApprovalRule struct {
	Principal     string             `yaml:"principal" mapstructure:"principal"`
	Account       string             `yaml:"account" mapstructure:"account"`
	Actions       []string           `yaml:"actions" mapstructure:"actions"`
	Pairs         []string           `yaml:"pairs" mapstructure:"pairs"`
	Strategies    []string           `yaml:"strategies" mapstructure:"strategies"`
	MaxOrder      map[string]float64 `yaml:"max_order" mapstructure:"max_order"`
	MaxCumulative map[string]float64 `yaml:"max_cumulative" mapstructure:"max_cumulative"`
	MaxCalls      int                `yaml:"max_calls" mapstructure:"max_calls"`
	MaxInFlight   int                `yaml:"max_in_flight" mapstructure:"max_in_flight"`
	// ValidFrom/ValidUntil bound the rule in time (RFC3339). ValidUntil is mandatory on real accounts (at most 30 days ahead).
	ValidFrom  string `yaml:"valid_from,omitempty" mapstructure:"valid_from"`
	ValidUntil string `yaml:"valid_until,omitempty" mapstructure:"valid_until"`
	// ReduceOnly restricts the rule to position-reducing actions (close_*, pause_entries, disable_job).
	ReduceOnly bool `yaml:"reduce_only,omitempty" mapstructure:"reduce_only"`
	// DailyMaxCalls/DailyMaxNotional cap dispatches per UTC day, checked in the same store transaction as the dispatch claim.
	DailyMaxCalls    int                `yaml:"daily_max_calls,omitempty" mapstructure:"daily_max_calls"`
	DailyMaxNotional map[string]float64 `yaml:"daily_max_notional,omitempty" mapstructure:"daily_max_notional"`
	// AllowSymbols is an optional extra whitelist of pairs on top of Pairs.
	AllowSymbols []string `yaml:"allow_symbols,omitempty" mapstructure:"allow_symbols"`
	// AllowParams optionally narrows set_job_params: only listed names, within [min,max] (and the strategy's declared range).
	AllowParams map[string]ParamRange `yaml:"allow_params,omitempty" mapstructure:"allow_params"`
}

// ParamRange is an inclusive numeric interval.
type ParamRange struct {
	Min float64 `yaml:"min" mapstructure:"min"`
	Max float64 `yaml:"max" mapstructure:"max"`
}

type GatewayReadConfig struct {
	TokenEnv  string              `yaml:"token_env,omitempty" mapstructure:"token_env"`
	TokenFile string              `yaml:"token_file,omitempty" mapstructure:"token_file"`
	Grants    map[string][]string `yaml:"grants" mapstructure:"grants"`
}

// GatewayLinkConfig makes the robot dial out to a fleet gateway (banbot.node.v1 over WebSocket).
// One node serves one runtime-bound account. The credential is a node token issued by the gateway.
type GatewayLinkConfig struct {
	Enable       bool                `yaml:"enable" mapstructure:"enable"`
	URL          string              `yaml:"url" mapstructure:"url"`                               // gateway origin, wss:// (ws:// only for loopback) 网关地址
	NodeID       string              `yaml:"node_id" mapstructure:"node_id"`                       // node ID bound to the node token 节点ID
	Label        string              `yaml:"label,omitempty" mapstructure:"label"`                 // display name shown by list_nodes 显示名
	TokenEnv     string              `yaml:"token_env,omitempty" mapstructure:"token_env"`         // environment variable holding the node token 节点令牌环境变量
	TokenFile    string              `yaml:"token_file,omitempty" mapstructure:"token_file"`       // file holding the node token 节点令牌文件
	DashboardURL string              `yaml:"dashboard_url,omitempty" mapstructure:"dashboard_url"` // public dashboard origin used in approval links 审批链接使用的dashboard地址
	Grants       map[string][]string `yaml:"grants,omitempty" mapstructure:"grants"`               // optional subject to account allowlist; empty accepts any subject the gateway authorizes 可选的主体白名单
	WriteActions []string            `yaml:"write_actions,omitempty" mapstructure:"write_actions"` // approval-request tools accepted from the gateway; empty disables writes 允许经网关提交申请的写工具
}

type UserConfig struct {
	Username     string            `yaml:"user,omitempty" mapstructure:"user"` // 用户名
	Password     string            `yaml:"pwd,omitempty" mapstructure:"pwd"`   // 密码
	PasswordHash string            `yaml:"pwd_hash,omitempty" mapstructure:"pwd_hash"`
	AllowIPs     []string          `yaml:"allow_ips" mapstructure:"allow_ips"`           // Allow access from specific IP addresses 允许从特定IP地址访问
	AccRoles     map[string]string `yaml:"acc_roles,omitempty" mapstructure:"acc_roles"` // Role permissions for different accounts 对不同账户的角色权限
	ExpireHours  float64           `yaml:"exp_hours" mapstructure:"exp_hours"`           // Token expiration time, default 168 hours token过期时间，默认168小时
	MCPLevel     string            `yaml:"mcp_level,omitempty" mapstructure:"mcp_level"`
}

/** ********************************** RPC Channel Configuration 渠道配置 ******************************** */

type MailConfig struct {
	Enable   bool   `yaml:"enable" mapstructure:"enable"`
	Host     string `yaml:"host" mapstructure:"host"`
	Port     int    `yaml:"port" mapstructure:"port"`
	Username string `yaml:"username" mapstructure:"username"`
	Password string `yaml:"password" mapstructure:"password"`
}

/** ********************************** Symbol FILTER标的筛选器  ******************************** */

type PairMgrConfig struct {
	Cron string `yaml:"cron" mapstructure:"cron"`
	// Offset limited quantity selection. 偏移限定数量选择。
	Offset int `yaml:"offset" mapstructure:"offset,omitempty"`
	// Limit the number of currencies 限制币种数量
	Limit int `yaml:"limit" mapstructure:"limit,omitempty"`
	// apply filters to static pairs force
	ForceFilters bool `yaml:"force_filters" mapstructure:"force_filters,omitempty"`
	// hold/close 品种切换时保留还是退出仓位
	PosOnRotation string `yaml:"pos_on_rotation" mapstructure:"pos_on_rotation"`
	UseLatest     bool   `yaml:"use_latest" mapstructure:"use_latest"`
}

// UNIVERSAL FILTER 通用的过滤器
type CommonPairFilter struct {
	Name  string                 `yaml:"name" mapstructure:"name"`
	Items map[string]interface{} `yaml:",inline" mapstructure:",remain"`
}

/** ********************************** Accounts 账户 ******************************** */

// AccountConfig is one trading account. It belongs to one trading venue (the `broker` of one or more markets):
// Venue names it, and may be omitted when the markets use a single trading venue. Prod/Test hold the credentials
// of the production and the test environment.
// 一个交易账户，绑定一个交易场所（某些市场的 broker）；只有一个交易场所时 venue 可省略。
type AccountConfig struct {
	Venue         string                   `yaml:"venue,omitempty" mapstructure:"venue"`
	Prod          *ApiSecretConfig         `yaml:"prod,omitempty" mapstructure:"prod"`
	Test          *ApiSecretConfig         `yaml:"test,omitempty" mapstructure:"test"`
	NoTrade       bool                     `yaml:"no_trade,omitempty" mapstructure:"no_trade"`
	StakeRate     float64                  `yaml:"stake_rate,omitempty" mapstructure:"stake_rate"`       // Multiple of billing amount relative to benchmark  相对基准的开单金额倍数
	StakePctAmt   float64                  `yaml:"-"`                                                    // The amount currently allowed when billing by percentage按百分比开单时，当前允许的金额
	MaxStakeAmt   float64                  `yaml:"max_stake_amt,omitempty" mapstructure:"max_stake_amt"` // Maximum amount allowed for a single transaction 允许的单笔最大金额
	Leverage      float64                  `yaml:"leverage,omitempty" mapstructure:"leverage"`
	MarginMode    string                   `yaml:"margin_mode,omitempty" mapstructure:"margin_mode"` // overrides the root margin_mode for this account
	MaxPair       int                      `yaml:"max_pair,omitempty" mapstructure:"max_pair"`
	MaxOpenOrders int                      `yaml:"max_open_orders,omitempty" mapstructure:"max_open_orders"`
	RPCChannels   []map[string]interface{} `yaml:"rpc_channels,omitempty" mapstructure:"rpc_channels"`
	APIServer     *AccPwdRole              `yaml:"api_server,omitempty" mapstructure:"api_server"`
}

// ApiSecretConfig is the credential block of one account in one environment (`prod` / `test`). Which fields are
// required is declared by the venue (CheckCredentials); Extra carries the venue-specific account options.
// 账户在一个环境下的凭据；必填字段由场所声明，extra 为场所专有的账户选项。
type ApiSecretConfig struct {
	APIKey    string `yaml:"api_key,omitempty" mapstructure:"api_key"`
	APISecret string `yaml:"api_secret,omitempty" mapstructure:"api_secret"`
	Password  string `yaml:"password,omitempty" mapstructure:"password"`
	// UID is an account / user id some venues need besides the key. It is an identifier, not a secret.
	UID string `yaml:"uid,omitempty" mapstructure:"uid"`
	// Token is an access token.
	Token string `yaml:"token,omitempty" mapstructure:"token"`
	// Extra is passed verbatim to the venue's account (keys converted from snake_case to CamelCase, like venue
	// options), e.g. `refresh_token`. Every value is treated as a secret.
	Extra map[string]interface{} `yaml:"extra,omitempty" mapstructure:"extra"`
}

type AccPwdRole struct {
	Pwd          string `yaml:"pwd,omitempty" mapstructure:"pwd"`
	PasswordHash string `yaml:"pwd_hash,omitempty" mapstructure:"pwd_hash"`
	Role         string `yaml:"role,omitempty" mapstructure:"role"`
}

type TimeTuple struct {
	StartMS int64
	EndMS   int64
}

// MarketRange selects instruments by data venue (or listing scope) and market selector, plus a time range.
// Venue and Market may be empty (every venue / every instrument). Exchange and ExgReal are the keys of the
// pre-0.4 export files: they are only read to reject such a file with a clear message (see Validate).
type MarketRange struct {
	Venue     string `yaml:"venue"`
	Market    string `yaml:"market"`
	TimeRange string `yaml:"time_range"`

	Exchange string `yaml:"exchange,omitempty"`
	ExgReal  string `yaml:"exg_real,omitempty"`
}

// Validate rejects the pre-0.4 keys: `exchange` was silently ignored otherwise and selected every venue.
func (r *MarketRange) Validate() error {
	if r == nil {
		return nil
	}
	if r.Exchange != "" || r.ExgReal != "" {
		return fmt.Errorf("export selector keys `exchange` / `exg_real` are replaced by `venue` (a venue id or listing scope): %q %q",
			r.Exchange, r.ExgReal)
	}
	return nil
}

type MarketSymbolsRange struct {
	*MarketRange `yaml:",inline"`
	Symbols      []string `yaml:"symbols,flow"`
}

type MarketTFSymbolsRange struct {
	*MarketSymbolsRange `yaml:",inline"`
	TimeFrames          []string `yaml:"timeframes,flow"`
}

// ExportConfig represents the export configuration
type ExportConfig struct {
	Klines     []*MarketTFSymbolsRange `yaml:"klines"`
	AdjFactors []*MarketSymbolsRange   `yaml:"adj_factors"`
	Calendars  []*MarketRange          `yaml:"calendars"`
}
