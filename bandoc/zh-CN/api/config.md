---
title: "config 包"
---

配置文件的用户操作见[配置指南](../guide/configuration.md)。嵌入程序推荐通过 `LoadSpec` 加载统一配置，再按引擎装配；运行中的任务只读取自己的 `config.Spec`（依赖中为 `deps.Config`），不读取 config 包级变量。

## 读取统一配置

```go
args := &config.LoadOptions{
    DataDir: "/path/to/data",
    Configs: config.ArrString{"experiment.yml"},
}
spec, err := config.LoadSpec(args, false)
if err != nil {
    return err
}
effective, yamlErr := spec.EffectiveYAML(true)
if yamlErr != nil {
    return yamlErr
}
_ = effective
```

`LoadSpec(args *LoadOptions, showLog bool) (*Spec, *errs.Error)` 读取默认文件、显式文件、内联 YAML 和显式 CLI 覆盖。`LoadRaw` 返回校验前的合并 YAML 树及每个键的来源（`Raw.Spec()` 校验并冻结）；`ParseSpec(data, path, env)`、`ParseSpecFiles(paths, showLog, env)` 不带 CLI 参数解析文档。普通读取不会迁移、备份或写回用户文件。未知配置键报错并给出最接近的已知键；以 `x-` 开头的根键被忽略（用于 YAML 锚点）。

| 类型 | 使用约定 |
| --- | --- |
| `LoadOptions` | 加载器的 CLI 覆盖项，含 `Configs`、`ConfigData`、`DataDir`、`NoDefault`、`Env`（`${VAR}` 展开策略，零值禁用）、`TimeRangeOptional`、时间/标的/周期/下单额覆盖；各命令专属参数不在其中，而在 `cli/<group>` 的 `Options`。`LogOptions` 保存日志文件/级别/时区并 `Install` 日志器 |
| `Raw` | 分层 YAML 合并出的一棵树，保留每个键的来源（文件 / 内联 / CLI / 环境变量 / 默认）；`Spec()` 校验它 |
| `Config` | 类型化的配置主体。`Policies []*RunPolicyConfig` 是唯一策略列表，`Policies[i].Engine` 选择引擎，`TimeSeriesPolicies()` / `PoliciesOf(engine)` 过滤；键、枚举、范围、默认值与文档由结构体 tag（`yaml`、`schema`、`doc`）声明 |
| `RunPolicyConfig` | 策略名、`Engine`（`time_series` 默认 / `factor`）、`StrategyID`、`Account`、`CapitalWeight`、`Factor`（因子引擎键）、`Markets`（运行的市场标签，空为全部市场）、周期、`refine_tf`、方向、pairs、`Universe`、`Roll`、`Params map[string]float64`、`PairParams` 及开单/筛选参数；`Def` / `DefInt` 声明搜索参数，`PairDup(market, symbol)` 返回带单个品种参数的策略（`pair_params` 的键为 `market@symbol` 或品种代码） |
| `Spec` | 一次运行经校验并冻结的配置：`View() *Config`（共享只读）、字段来源、内容哈希、目录与展示时区。引擎与 Runtime 都持有 `*Spec`，需要改动时派生新的 |

`LoadOptions.ExplicitFlags` 标记调用方真正传入的 flag；直接以 Go 构造参数时，如需用零值/空值覆盖 YAML，也要提供相应标记。`Pairs`、`TimeFrames` 为逗号分隔的字符串列表，由 `Init()` 拆分。

## 宿主嵌入：解析不可信配置 {#embedding}

所有进程内解析配置文本的入口都**必须显式给出展开策略** `config.EnvPolicy`：`ParseRaw`、`ParseSpec`、`ParseSpecFiles`、`ParseStored`、`UpgradeConfig` 的最后一个参数，以及 `LoadOptions.Env`（`LoadSpec`、`LoadRaw`、`LoadStored`）。零值是「禁用」，忘记设置不会读到环境。

| 构造 | 含义 |
| --- | --- |
| `config.EnvDisabled()` | 拒绝所有 `${VAR}`，类型化问题 `env_expand_disabled` |
| `config.EnvExpandAll()` | 读整个进程环境（命令行行为；只用于操作者自己的文件） |
| `config.EnvAllow("A", "B")` | 只读列出的变量，其余按未设置 |
| `config.EnvLookup(func(name string) (string, bool))` | 由调用方决定每个名字的值 |
| `config.EnvKeepLiteral()` | 把 `${VAR}`、`${VAR:-x}`、`$${` 当作普通文本原样保留，不读变量、不报问题；只用于只存储、重新展示配置而从不运行它的宿主 |

`EnvKeepLiteral()` 解析出的 `Spec` 带标记（`Spec.EnvLiteral()`）：占位符文本不是值，`ForRuntime()`（以及所有运行路径）以 `env_literal_not_runnable` 拒绝它；此时 `EffectiveYAML`/`MarshalYAML` 不转义 `${`，占位符原样写回。类型不是字符串的字段（`port: ${PORT}`）得到的是文本，与任何类型不符的文本一样报错或在已存快照中降为警告。**不要用它解析要运行的配置**：把 `${API_KEY}` 当作真实密钥字符串运行是危险的，所以运行必须使用能展开的策略。

每个 `env_*` 问题都带字段路径（`Issue.Field`，消息以该路径开头）；`env_var_missing` 与 `env_expand_disabled` 还在消息里写出变量名，`env_var_invalid`（语法不合法）只给字段，不回显引用文本（可能是误写的密钥）。任何情形都不含值。已存快照（`ParseStored`）把同样的问题降为 `Spec.Warnings()` 中的警告，文字相同，前缀为文档名；展开不可用时引用展开为空串。

嵌入 banbot 解析用户提交配置的宿主（站点、校验服务）必须：对用户文本传 `EnvDisabled()` 或 `EnvAllow`/`EnvLookup`，不要传 `EnvExpandAll()`；`UpgradeConfig(raw, env)` 的有效性检查同样按 `env` 读变量，传 `EnvDisabled()` 时所有引用取占位默认值；把返回的 `[]config.Issue`、`*errs.Error`、`Spec.Warnings()` 原样给用户是安全的（展开值已替换为 `***`），但 `EffectiveYAML(false)` 含全部值，对外只给 `EffectiveYAML(true)`。需要让 worker 在执行时展开的配置，把原文交给 worker，不要在宿主展开后转交。

**展示配置原文。** `config.RedactConfigText(text)` 遮蔽配置文本中的凭据后再展示或写日志，输入不必通过校验：只掩取值（凭据键、`mail`/`venues`/`accounts.*.prod|test`/`markets.*.options` 等凭据块、通知渠道凭据、DSN 与 webhook、`user:password@`），键名、键序、嵌套（映射、列表、列表内映射、flow 写法）、锚点与别名、注释都保留，输出是解析结果与输入有相同键路径的合法 YAML；`${VAR}` 占位符保留（`:-默认值` 被掩）；注释里的 `key: 密钥` 行同样被掩；重复调用结果不变。不是合法 YAML 的文本按缩进逐行处理并失败即关闭：凭据键与凭据块之下的所有行（含多行值与 flow 续行）都被掩，原文不会原样返回。

## Spec API

| API | 结果/用途 |
| --- | --- |
| `View() *Config` | 只读配置；不得经它写入（`internal/archtest` 会拒绝） |
| `Derive(change func(*Config)) *Spec` / `DeriveForRun` / `WithDirs` / `Clone` | 对深拷贝施加改动后得到新 Spec；`DeriveForRun` 还会去掉 `api_server`、`rpc_channels`、`mail` |
| `Engines() []string` | 当前策略所需引擎 |
| `Origin(field) (FieldOrigin, bool)` | 字段来源，包含 `Source`、`Kind`（`file`、`inline`、`cli`、`default`）与 `Env`（值来自 `${VAR}`） |
| `EffectiveYAML(redact bool) ([]byte, error)` | 生效 YAML；true 时脱敏，高级路径解析为可独立加载的输出 |
| `Hash() (string, error)` | 生效配置身份哈希 |
| `ResolvePath(field string) (string, error)` | 按最终字段来源文件解析相对路径；`@` / `$` 依赖数据目录，`:memory:` 保留原义 |
| `WithExecutionMode(mode, source string) *Spec` | 返回记录执行模式覆盖及来源的新副本 |
| `ForRuntime() (*Spec, *errs.Error)` | 补齐声明的默认值，按 banexg 注册表校验市场、场所与账户，并准备时序策略；因子策略原样保留 |

例如 `spec.ResolvePath("data.archive")` 按实际提供该字段的文件定位。内联/CLI 层按数据目录定位；没有目录时使用当前工作目录。缺少字段、路径为空或缺少必要基准时返回错误。

`LoadRuntimeSpec(args *LoadOptions)` 按进程数据目录加载并返回归一化后的 Spec。`Config.CheckTimeSeriesOnly()` 是仅时序工具（优化器）的守卫：拒绝因子策略、`data`/`execution` 覆盖及 `capital_weight` / `account` / `id` 字段。

## 配置结构与验证

省略 `engine` 的策略按时序引擎运行并保留开放参数 `More`；显式 `time_series` / `factor` 启用策略身份（`id`）、账户和资本份额语义。引用的账户必须存在，同账户 ID 不可重复，多策略预算需明确且合计不得超过 1。`CapitalWeight` 与开单倍率 `stake_rate` 不同。`ValidateLiveEnv(env string) error` 是实盘与模拟盘路径对 `env` 的校验：接受空值（随后归一为 `dry_run`）、`prod` 与 `dry_run`，拒绝 `test`。

规范 YAML 把因子字段直接放在 `run_policy[]`，公共执行默认值放 `execution`，账户覆盖放 `accounts.<name>`。`config_version` 非必需（可写 1 或 2）；`factor` 包装和 `execution.accounts` 写法同样可读，但同层同字段双路径冲突会被拒绝。高级字段按允许键和类型校验。

配置必须是无重复键的单文档 YAML mapping。`run_policy`、`wallet_amounts`、`fatal_stop`、`historical_coverage` 后层整块替换，其他映射通常深合并。时间表示切换及环境变量展开见[配置指南](../guide/configuration.md)。

## 市场、场所与账户

根 `markets` 必填，至少一个市场。`Config.Markets map[string]*MarketConfig` 的键是用户取的市场标签（匹配 `^[a-z][a-z0-9_]*$`），`Config.Venues map[string]map[string]interface{}` 是传给各场所适配器的参数，`Config.BaseCurrency` 是单笔金额、钱包与账户权益的计价货币，`Config.FxRates` 是固定汇率（`"FROM/TO": rate`）。

| `MarketConfig` 字段 | yaml | 说明 |
| --- | --- | --- |
| `Profile` | `profile` | 规则 profile；标签本身是内置 profile 时可省略（`IsRuleProfile(name)`） |
| `Venue` | `venue` | 行情与下单是同一场所时的简写，不能与 `data`/`broker` 同写 |
| `Data` / `Broker` | `data` / `broker` | 行情场所（须能提供 K 线）与下单场所；没有 `broker` 的市场只能研究和回测 |
| `Type` | `type` | 场所市场类型：`MarketTypes`（spot / margin / linear / inverse / option），空为场所默认 |
| `Asset` / `Kind` / `Quote` / `Settle` | `asset` / `kind` / `quote` / `settle` | 品种过滤，可写单个值或列表；`MarketAssets`、`MarketKinds`（spot / perp / future / option）列出允许值 |
| `Adjust` | `adjust` | 读取 bar 时的复权：`MarketAdjusts`（none / pre / post），空为 pre |
| `Options` | `options` | 仅对本市场生效的场所参数，覆盖在 `venues.<id>` 之上 |
| `Roll` | `roll` | 连续合约换月，`*RollConfig` |
| `Universe` | `universe` | 本市场的品种池，`*UniverseConfig` |

`MarketConfig.DataVenue()` / `TradeVenue()` 返回市场的行情场所与下单场所（后者为空表示只能研究和回测）。`(*Config).NormalizeMarkets()` 校验 `markets`、`venues`、`base_currency`、账户的场所绑定和各策略的 `markets` 并补全默认值（由 `NormalizeRuntime` 调用，只查询 banexg 注册表与内置规则 profile，不创建会话）；`base_currency` 省略时，只有各市场首个 `quote` 是同一种货币才能推导。`pegged_currencies`（可选）列出与 `base_currency` 1:1 计价的币种（如稳定币）：只有基准货币和它们按 1 计价，`ParityCurrencies()` 返回这个集合；其它币种需要自己的行情或汇率，不会因名称含 USD 而被当成 1。相关方法：`MarketLabels()`（升序市场标签）、`PolicyMarkets(policy)`（策略运行的市场）、`TradeVenues()`（全部下单场所）、`QuoteCurrencies()`（基准货币在前的计价币列表）、`VenueOptions(venue, market)`（合并后的场所参数）、`UniverseOf(policy, label)`（策略自己的品种池，否则市场的）。`SingleMarket(label, venue, marketType)` 为代码中构造的配置生成单市场的 `markets`。

`UniverseConfig` 写在 `markets.<label>.universe` 或 `run_policy[].universe`（后者优先）：至多一个产出器 `Symbols`（`symbols`）、`Index`（`index`）、`Future *FutureUniverseConfig`（`future`：`product`/`products`、`mode` 为 `main` 或 `chain`、`depth`、`min_days`）、`Producer` + `Args`（`producer`、`args`），都不写表示市场内全部上市品种；`TopBy`（`top_by`：amount / quote / volume）、`Max`、`MinValue`、`BackPeriod` 排名，`Filters` 为其后的过滤器。`ProducerKind()` 返回 symbols / index / future / producer / listed，`Normalize(path)` 拒绝未知键与多个产出器。

`AccountConfig` 是根 `accounts.<name>` 的一个交易账户：`Venue`（`venue`，绑定的下单场所，只有一个下单场所时可省略）、`Prod` / `Test`（`*ApiSecretConfig`，生产与测试环境的凭据）、`NoTrade`、`StakeRate`、`MaxStakeAmt`、`Leverage`、`MaxPair`、`MaxOpenOrders`、`RPCChannels`、`APIServer`。`ApiSecretConfig` 的字段为 `api_key`、`api_secret`、`password`、`uid`、`token`、`extra`；哪些必填由场所声明，`CheckCredentials(venue, secret)` 校验。`Secret(venue, env)` 选出账户在某场所某环境的凭据，`TradesOn(venue)` 表示账户是否可向该场所下单（已绑定该场所，或未绑定的模拟账户），`HasCredentials()` 表示是否带凭据。

场所、市场类型与计价币只在 `markets` 下声明；`markets.<label>` 下的未知键在加载时报错。凭据不嵌套在场所名下，写作 `accounts.<name>.venue` 与同级的 `prod`/`test`。

`markets.<label>.roll`（`RollConfig`：`rule`（`RollKinds`：lead 默认 / calendar / venue）/`rank`/`lead_days`/`expiry_days`/`guard_days`/`close_retry_bars`，`Normalize` 校验规则名与非负值，`Guard()` 给出到期保护天数（默认 1，负数关闭），`CloseRetries()` 给出旧腿平仓重试 bar 数（回测与实盘共用），默认 5，负数不重试；`on_close_fail`（`hold` 默认/`retry_next_session`，`CloseFail()`）决定实盘重试用尽后的处理）与 `run_policy[].roll`（`RollPolicies`：`auto` 默认/`manual`/`close_only`，`RollPolicyOf`）配置连续合约换月，见[连续合约](../guide/strat_custom.md#continuous)。

常用根结构包括 `DatabaseConfig`（`DbType`、`Url`、`SIDRegistryURL` 等）、`APIServerConfig`、`UserConfig`、`PairMgrConfig`、`StratPerfConfig` 和 `AccountConfig`。完整 YAML 字段以配置模板为准；凭据在根 `accounts`，不能用执行账户配置替代真实交易授权。键的含义见[配置指南](../guide/configuration.md)。`Config.LLMModels` 对应 `llm_models`，`GetLLMModel(name) (*llm.LLMModelConfig, error)` 按名读取，`GetLLMModelNames() []string` 返回升序模型名。`RPCChannels` 是类型配置映射，支持 `wework`、`mail`/`email`、`telegram`；根 `Webhook` 是消息模板。通知参数见[通知指南](../guide/notifications.md)。

## 策略参数约束 {#params}

策略工厂内可用 `RunPolicyConfig.Require` / `Requiref` 声明跨参数约束，条件不成立时 panic 为 `*BadParamError`（错误码 `core.ErrBadConfig`）。

```go
func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    fast := pol.Def("fast", 5, nil)
    slow := pol.Def("slow", 20, nil)
    pol.Require(fast < slow, "fast must be less than slow")
    pol.Requiref(slow >= 2, "slow=%v is too small", slow)
    return &strat.TradeStrat{Spec: strat.Spec{WarmupNum: int(slow)}}
}
```

| API | 说明 |
| --- | --- |
| `(*RunPolicyConfig).Require(cond bool, msg string)` | `cond` 为假时 panic |
| `(*RunPolicyConfig).Requiref(cond bool, format string, args ...any)` | 同上，printf 风格消息 |
| `NewBadParamError(policy, msg string) *BadParamError` | 构造错误；含 `Policy`、`Message` 字段，`BanError()` 返回底层 `*errs.Error` |
| `AsBadParamError(value any) (*BadParamError, bool)` | 从 `recover()` 值或被包装的 error 中取出 |
| `CoerceBadParamError(pol *RunPolicyConfig, recovered any) *BadParamError` | 把策略构造函数的任意 panic 值转为 `*BadParamError` |

## 兼容接口与写回

| API | 边界 |
| --- | --- |
| `ResolveDataDir(explicit)` | 显式 `--datadir` 值优先于环境变量 `BanDataDir`，返回绝对路径（不读写包级状态；解析结果经 `Spec.DataDir()`、`Spec.StrategyDir()` 传递）；路径前缀解析用 `Spec.ParsePath` |
| `(*Config).DumpYaml() ([]byte, *errs.Error)` / `(*Config).Desensitize() *Config` | 导出配置为 YAML / 返回屏蔽了凭据、场所参数等敏感信息的副本 |
| `ParseTimeRange(raw)` | 返回起止毫秒时间戳和 error |
| `GetExportConfig(path)` / `LoadPerfsWithCoreState(inDir, state *core.State, perfCfg *StratPerfConfig)` | 数据导出配置 / 把已保存的策略性能加载到指定任务状态 |

编辑器写回使用 `WriteConfigAtomic(path string, expected, candidate []byte) *errs.Error`：`expected` 是读取时原始字节，并发修改会拒绝写入；内部校验后原子替换，保留权限。加载不自动触发写回。场所参数从只读的 `Spec.View()` 用 `VenueOptions(venue, market)` 读取。更多生命周期约定见 [Runtime API](./runtime.md)。
