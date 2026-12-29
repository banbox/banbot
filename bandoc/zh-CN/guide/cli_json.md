---
title: "CLI JSON 契约"
---

机器可读的命令行输出是带版本的契约：每份文档都带 `schema_version`，同一版本内只增补字段，破坏性变更提高整数版本。输出中不含凭据、DSN 或 API 密钥；消息写出前已脱敏。

| 输出 | 开关 | 通道 | `schema_version` |
| --- | --- | --- | --- |
| [查询信封](#查询信封) | `--json` | stdout | 信封 `version` 1 |
| [`validate`、`explain`](#bot-validate-json-bot-explain-json) | `--json` | stdout（`data`） | 1 |
| [`tool validate-config`](#bot-tool-validate-config-json) | `--json` | stdout（`data`） | 1 |
| [`tool check-account`](#bot-tool-check-account-json) | `--json` | stdout（`data`） | 3 |
| [`tool position-mode`](#bot-tool-position-mode-json) | `--json` | stdout（`data`） | 1 |
| [`tool config-upgrade`](#bot-tool-config-upgrade-json) | `--json` | stdout（`data`） | 2 |
| [`tool migrate-strategy`](#bot-tool-migrate-strategy-json) | `--json` | stdout（`data`） | 3 |
| [`tool compare-orders`](#bot-tool-compare-orders-json) | `--json` | stdout (`data`) | 1 |
| [`tool sdk-imports`](#bot-tool-sdk-imports-json) | `--json` | stdout（`data`） | 1 |
| [`tool db-migrate`](#bot-tool-db-migrate-json) | `--json` | stdout（`data`） | 1 |
| [`version`](#bot-version-json) | `--json` | stdout（`data`） | 1 |
| [`tool factor-analysis`](#bot-tool-factor-analysis-json) | `--json` | stdout（`data`） | 1 |
| [`tool factor-snapshot`](#bot-tool-factor-snapshot-json) | `--json` | stdout（`data`） | 1 |
| [目录与覆盖查询](#目录与覆盖查询) | `--json` | stdout（`data`） | 1 |
| [行情与参考数据读取](#行情与参考数据读取) | `--json` | stdout（`data`） | 1 |
| [因子会话查询](#因子会话查询) | `--json` | stdout（`data`） | 1 |
| [离线目录](#离线目录) | `--json` | stdout（`data`） | 1 |
| [导出与导入工具](#导出与导入工具) | `--json` | stdout（`data`） | 1 |
| [进度行](#进度行) | `--progress-format json` | stdout 或 `--progress-fd` | 1 |
| [致命错误行](#致命错误行) | `--error-format json` | stderr | 1 |

## 查询信封

带 `--json` 的命令输出一个对象：成功为 `{"version":1,"data":...}`，查询本身失败为 `{"version":1,"error":{"code":"…","message":"…"}}`。退出码 `0` 成功，`2` 为参数、查询或输出失败。stdout 只有这一份 JSON 文档：日志和其他提示写入 stderr，整个 stdout 可直接按 JSON 解析（所有带 `--json` 的命令都如此）。文档中声明为列表或映射的字段永远输出为 `[]`/`{}`，不会是 `null`（个别字段在契约中明确可为 `null`，如表达式目录里前端形式的 `params`）。参见[使用 bot 命令](./bot_usage.md)。

查询失败的 `error.code`：命令自己的查询码（`invalid_artifact`、`no_decision`、`bounds_exceeded` 等）原样给出；其余失败取与 `--error-format json` 相同的分类码（见[致命错误行](#致命错误行)），没有分类的失败才是 `query_failed`。分类码的 `message` 是固定的安全文案，不引用底层错误文本（不含主机、用户、库名、路径、连接串）；失败带规则码或字段时附 `error.details{reason, field}`，即致命错误行的 `detail` 与 `field`。常见的有：配置没有 `database` 段为 `bad_config`（`reason` 为 `database_required`，`field` 为 `database`）；没有数据目录且未给配置为 `bad_config`（`reason` 为 `datadir_required`）；数据库连不上为 `db_conn_failed`；本机 QuestDB 未运行且未安装为 `storage_backend_missing`；指定的配置文件读不了为 `io_read_failed`。退出码恒为 `2`，与分类无关，按 `error.code` 分支。目录与行情读取命令（`orm/readmodel`）沿用各自的 `invalid_config`、`database_unavailable`、`database_read_failed`。

## `bot validate --json` / `bot explain --json`

`bot validate --spec formula.yml --json` 编译独立因子表达式并输出编译结果；`bot explain --spec formula.yml --json` 输出同一份结果，供查看节点、预热与输入。两个命令同样接受 `--error-format json`。

```json
{"version":1,"data":{
  "schema_version":1, "diagnostics":[], "hash":"…", "timeframe":"1h",
  "outputs":["…"], "nodes":[…], "warmup":{…}, "retention":{…}, "inputs":[],
  "combine":{"Columns":[], "Method":"", "Weights":{}}}}
```

`diagnostics[]` 是不阻断编译的警告（`severity`、`code`、`path`、`line`、`column`、`message`），无警告时为 `[]`。表达式无法编译（文件不可读、YAML 不合法、表达式不合规）时，无论带 `--json` 还是 `--error-format json`，错误码都是 `invalid_expression`，退出码 `2`；`error.details` 为 `{schema_version, diagnostics[]}`，每条诊断给出出错的路径与行列。缺少 `--spec` 为 `invalid_arguments`，同样退出码 `2`。不带 `--json` 时，`validate`/`explain` 输出原编译结果文本。

## `bot tool validate-config --json`

按提交回测时的方式静态校验回测配置，不连数据库、不读归档、不联网。命令本身不会失败：配置有问题时结果为 `ok: false`，仍输出在 `data` 中，退出码为 `2`。

```json
{"version":1,"data":{
  "schema_version":1, "ok":false, "engines":[], "strategy_count":0,
  "problems":[
    {"code":"venue_unknown","field":"markets.crypto.venue","message":"markets.crypto.venue: unknown venue \"x\", registered venues: …","severity":"error"}
  ]}}
```

| 字段 | 含义 |
| --- | --- |
| `ok` | 没有 `error` 级问题时为 `true` |
| `engines`、`strategy_count` | `run_policy` 的引擎与策略条目数；`ok` 为 false 时为空/0 |
| `problems[].code` | 稳定的规则码，不会改义 |
| `problems[].field` | 被规则拒绝的配置路径（`markets.crypto.venue`、`run_policy[0].name`、`leverage`）；问题不针对单个字段时为空 |
| `problems[].message` | 已脱敏的说明：连接串与凭据值被遮蔽或不出现 |
| `problems[].severity` | `error` 或 `warning`；警告（`data_not_checked`、`factor_definition_not_checked`、`secret_in_user_config`）不使 `ok` 为 false |
| `execution[]` | 只在 `--for live` 且为纯时序实盘时出现（省略表示不适用）。每个通过的交易账户一项，是 `bot trade` 实际使用的有效执行声明：`account`、`topology`（`hub`/`embedded`）、`hub`（`in_process`：`bot trade` 自己承载 Hub；`external`：设了 `hub_socket`，使用运行中的 `bot hub`；仅 topology 为 `hub` 时有）、`hub_socket`（仅 external）、`settlement_currency`、`capital`、`leverage`、`margin_rate`、`max_account_margin`、`max_virtual_gross`、`strategy_gross_limit`、`funding_policy`、`store`（仅内嵌拓扑：Hub 把账本放在 `<数据目录>/execution/<哈希>/`）、`sender_lease_dir`（路径相对数据目录）、`instruments[]{id,sid,source}` 与 `sources`（每个值来自 `config` 还是 `derived`；`leverage` 还可为 `not_applicable`，被全额支付账户收紧的值为 `clamped`）与 `fully_paid`（仅为真时出现）。账户交易全额支付的市场（场所会话为 `spot`）时，杠杆不适用：`leverage` 为 1、`margin_rate` 为 1、`max_virtual_gross`/`strategy_gross_limit` 等于资本，不论根级 `leverage` 写多少（此时 `sources.leverage` 为 `not_applicable`，没写杠杆则为 `derived`）；`margin` 会话、合约、期权与未写市场类型的会话保持杠杆。该账户自己写的 `accounts.<名>.leverage` 大于 1、`accounts.<名>` 下的 `margin_rate` 小于 1 或总额上限大于资本（根级 `execution` 共用，不报错，但对该账户收紧为 `margin_rate` 1、上限不超过资本，`sources` 对应键为 `clamped`）是错误 `execution_leverage_unsupported`。不含凭据。同一版本内只增补，`schema_version` 仍为 1 |
| `execution[].registration` | Hub 账户的登记对比（`schema_version` 1）：`status`（`compared`/`no_data_dir`/`no_registration`/`unreadable`/`embedded`）、`reason`、`revision`、`fields[]`（`{field, subject, registered, config, verdict, code, reason}`，`verdict` 为 `unchanged`/`will_apply`/`will_refuse`/`decided_at_start`，`code` 是启动时的规则码 `registration_*`）、`not_compared[]`（`{field, reason}`，只有需要场所市场元数据的项，现为 `instrument_descriptors`）。对比的字段与启动相同：`account_capital`、`capital` 与 `strategy_gross_limit`（按策略）、`margin_rate`、`max_account_margin`、`max_virtual_gross`、`leverage`/`margin_mode`（按品种）、`position_mode`、`paper_cash`/`paper_fee`/`paper_slippage`/`paper_funding`（非 prod）、`exchange`/`takeover`（身份）、`instruments`（按符号）。启动时被拒绝的修改以致命错误码 `registration_change_refused`（退出码 3）报告，`detail` 为规则码、`field` 为首个字段（新增字段） |
| `storage` | 只在 `--for live` 与 `--for backtest` 出现，**总是**出现：数据库配置解析出的后端 `{backend, source, local, questdb_installed, questdb_listening, needs_install}`。`source` 为 `db_type`、`port`、`assumed_probe`，或 `local_default`：配置没有 `database.url` 时报告**运行本命令的这台机器**的本机默认后端（QuestDB 在 127.0.0.1:8812；`db_type: timescale` 时为 TimescaleDB 在 127.0.0.1:5432），即工作机自己的默认层补全连接串后会用到的那个。本机 QuestDB 既未运行也未安装时，有 url 的配置给警告 `storage_backend_missing`，没有 url 的给警告 `storage_local_default_missing`；都不是错误，因为启动机器可能不是校验机器（站点生成的配置不带连接串，连接串在工作机的本机层）。不连库、不下载 |

问题来自依次运行的几层：加载（YAML、未知键、类型、时间范围）、schema（枚举、范围、必填）、策略与市场（在副本上执行 `NormalizeRuntime`）、回测预检（策略名、因子定义）。前一层通过后才运行后一层；每层会一并报告它能发现的全部问题。

`--user-level` 把 `--config` 文件和 `--config-data` 视为用户级配置，其中的字面凭据产生警告 `secret_in_user_config`（`field` 为配置路径，消息不含值；来自 `${VAR}` 的值不报，详见[配置](./configuration.md#凭据与环境变量)）。`${VAR}` 未设置为错误 `env_var_missing`，引用语法不合法为 `env_var_invalid`，消息只含字段与变量名。

`--for` 选择校验目的：`backtest`（默认，与回测提交一致：时序策略要求时间范围，并运行回测预检）或 `config`（只运行配置规则：键、类型、市场、策略、预算；不要求 `time_start`/`timerange`，不运行回测预检；写了时间范围仍会被校验，`engines`、`strategy_count` 照常给出）。部署或存档用的配置用 `--for config`。`live`：配置规则加 `trade` 启动前不需要网络和数据库的静态预检（`entry.InspectLiveRunSpec`）：不要求时间范围，不运行回测预检，`engines`、`strategy_count` 照常给出。预检依次是运行计划（`NewRunPlan`：实盘环境只允许 `prod`/`test`/`dry_run`、时序策略的显式 `execution` 声明、引擎路由、策略所用账户、拓扑；规则码 `live_env`、`embedded_forbidden`、`hub_funding_policy`，其余为 `live_plan_invalid`）、策略（已注册的策略名 `strategy_not_found`，因子定义与因子实盘计划；受 `--skip-strategy-names` 影响）、`prod` 与 `test` 环境下每个交易账户的券商凭据字段（`account_credentials_missing`，字段由 banexg 描述符声明）、`api_server` 的安全项与各账户/用户角色（`api_server_invalid`；未知角色为警告 `role_unknown`）、通知渠道（`rpc_channel_type_unknown`、`rpc_channel_unknown`、`rpc_channel_name_required`）。**需要联网的检查不在其中**：凭据是否有效、交易权限、持仓模式与保证金模式、余额与 `wallet_amounts` 的对比，由 [`tool check-account`](#bot-tool-check-account-json) 负责。

`--no-env-expand` 拒绝 `${VAR}`（`env_expand_disabled`），不读取进程环境；默认按命令行行为展开；所有读取配置的命令都有这个参数（见[配置](./configuration.md#凭据与环境变量)）。展开出的值不会出现在任何 `message` 中。

`--skip-strategy-names` 跳过需要已编译策略的检查：已注册的时序策略名（`strategy_not_found`）和因子定义的 Go builder（`definition_not_found`；其后的因子规则随之跳过，并给出警告 `factor_definition_not_checked`）。其余纯配置规则照常运行，因此站点可在没有策略二进制时预检配置。

规则码（列表会增长；未知规则码应按不透明的 `error` 处理）：

| 层 | 规则码 |
| --- | --- |
| 加载 | `config_not_yaml`、`yaml_syntax`、`datadir_required`、`database_required`（命令需要库而配置没有 `database` 段）、`unknown_key`、`invalid_value`、`time_invalid`、`time_range_required`、`env_var_missing`、`env_var_invalid`、`env_expand_disabled`、`env_literal_not_runnable`、`secret_in_user_config`（警告）、`config_invalid`（尚无专属码的规则） |
| Schema | `required`、`enum_invalid`、`below_min`、`above_max`、`not_a_number`、`advanced_unknown_field`、`advanced_invalid` |
| 策略 | `policy_name_required`、`policy_engine_unsupported`、`policy_factor_override`、`policy_key_conflict`、`strategy_id_duplicate`、`capital_weight_invalid`、`capital_weight_missing`、`capital_weight_sum`、`policy_roll_unknown`、`account_unknown`、`account_not_tradable` |
| 市场 | `markets_required`、`market_label_invalid`、`market_venue_required`、`market_venue_conflict`、`venue_unknown`、`venue_no_klines`、`venue_no_trading`、`venue_no_testnet`、`profile_required`、`profile_unknown`、`market_type_unknown`、`market_adjust_unknown`、`market_filter_unknown`、`market_unknown`、`base_currency_required`、`base_currency_ambiguous`、`account_venue_invalid` |
| 预检 | `run_policy_required`、`strategy_not_found`、`definition_not_found`、`preflight_failed`（尚无专属码的规则）、`invalid_config`（文本可能引用输入值而被隐去的加载失败） |
| 实盘（`--for live`） | `live_env`、`embedded_forbidden`、`hub_funding_policy`、`live_plan_invalid`、`execution_invalid`、`execution_instruments_empty`、`execution_instrument_invalid`、`execution_settlement_ambiguous`、`execution_capital_missing`、`execution_capital_shared`、`execution_margin_rate_invalid`、`execution_leverage_invalid`、`execution_limit_invalid`、`execution_funding_policy_invalid`、`execution_key_unsupported`、`execution_store_invalid`、`execution_store_duplicate`、`account_credentials_missing`、`account_venue_invalid`、`account_market_type_invalid`、`account_session_ambiguous`、`market_without_account`（警告）、`api_server_invalid`、`role_unknown`（警告）、`rpc_channel_type_unknown`、`rpc_channel_unknown`、`rpc_channel_name_required` |

## `bot tool check-account --json`

按 `trade` 启动时的账户检查（凭据、交易权限、持仓/保证金模式、余额，复用 `preflight.CheckAccount`），用配置 `env` 对应的凭据（`env: test` 用 `test` 凭据并连接测试网，`env: prod` 用 `prod` 凭据）对配置中的可交易账户做只读体检；`--env prod|test` 显式覆盖。`dry_run` 环境的账户没有凭据，全部以 `dry_run_env` 跳过（需要体检时加 `--env prod|test`）；不下单、不撤单，不打开数据库，不取账户租约，因此可以与同一账户正在运行的机器人并行执行（只创建场所会话，读取市场表、余额与账户权限）。`--account NAME` 只查一个账户（不是可交易账户时为 `invalid_arguments`）。不需要时间范围；配置来源与 `validate-config` 相同（`--config`、`--config-data`、`--no-default`、`--datadir`、`--no-env-expand`）。

每个账户按场所的市场类型逐个体检、逐个报告，每个类型用一个该类型的场所会话（与 `trade` 启动时打开的会话相同）。`--type` 选择市场类型，取值与配置 `markets.<label>.type` 相同：

| `--type` | 体检的市场类型 |
| --- | --- |
| 省略 | 配置中绑定该账户的各市场所声明的类型（不是场所适配器的默认类型）；未写 `type` 的市场按场所默认类型体检并以该类型报告 |
| `spot`、`margin`、`linear`、`inverse`、`option`（可重复或逗号分隔） | 指定的类型，配置未声明的也可以 |
| `all` | 场所适配器单独读取账户状态的全部市场类型（banexg `Describe(venue).AccountMarkets`，如 binance 为 `spot`、`margin`、`linear`、`inverse`） |

指定的类型既未在配置中声明、场所适配器也不单独读取其账户时，该类型以 `market_type_not_offered` 跳过，不会用别的类型的账户代答。`wallet_amounts` 的余额下限只作用于配置声明的类型，且每个账户只与自己结算币种的资本比较（`accounts.<名>.wallet_amounts` 优先，否则根级 `wallet_amounts`）：账户恰好交易一个市场类型时，该类型钱包的余额须不低于资本的 1/3；声明了多个类型时，取这些类型中余额最大的钱包比较（金额不在钱包之间拆分，统一账户在每个类型上报告同一余额），不达标则各声明类型均为 `failed`。该检查与 `trade` 启动时的账户检查是同一实现。取值非法（或 `all` 与其他值同时出现）为 `invalid_arguments`。

`--ledger-exists true|false` 说明账户的账本是否已存在，不看数据目录：检查跑在另一台机器上（如站点）而机器人在工作机时使用；省略则按数据目录判断。`capital_issue.ledger_source` 报告采用的是哪种：`flag` 或 `datadir`。

退出码与 `validate-config` 一致：`0` 全部通过（被跳过的账户或类型不算失败），`2` 有任一账户的任一市场类型失败（结果仍在 `data` 中）或参数/配置错误（此时是 `error` 信封）。

```json
{"version":1,"data":{
  "schema_version":3, "env":"prod", "selection":"all", "ok":false, "checked":1, "failed":1, "skipped":1,
  "accounts":[
    {"account":"main","venue":"binance","status":"failed","market_types":[
      {"market_type":"spot","markets":[],"status":"passed","trade_allowed":true,
       "summary":"main Trade:Yes …","errors":[],"warnings":[]},
      {"market_type":"linear","markets":["crypto"],"status":"failed","position_mode":"oneway","position_policy":"oneway","margin_mode":"cross","trade_allowed":true,
       "summary":"main Trade:Yes …","errors":["Balance fetch failed: [Unauthorized] invalid key ***"],"warnings":[]}
    ]},
    {"account":"paper","venue":"binance","status":"skipped","reason":"no_credentials","market_types":[]}
  ]}}
```

| 字段 | 含义 |
| --- | --- |
| `env` | 实际体检的环境：`prod`、`test` 或 `dry_run`（无可检查内容） |
| `selection` | 市场类型的选择方式：`declared`（省略 `--type`）、`all` 或 `explicit`（指定了类型） |
| `ok` | 没有任何账户的任何市场类型失败时为 `true` |
| `checked`、`failed`、`skipped` | 已检查、失败、跳过的账户数（`checked` 不含跳过的） |
| `accounts[].status` | 账户汇总：有市场类型失败为 `failed`，否则有通过的为 `passed`，否则 `skipped` |
| `accounts[].reason` | 整个账户被跳过的原因：`no_credentials`（账户在该环境没有凭据，如纸面账户）、`dry_run_env`（环境为 `dry_run`）或 `no_trading_venue`（没有带券商的市场绑定该账户）；此时 `market_types` 为 `[]` |
| `accounts[].venue` | 账户的交易场所 |
| `accounts[].market_types[]` | 每个体检的市场类型一项（恒输出）；以下字段都在其中 |
| `market_type` | 场所会话的市场类型（`spot`/`margin`/`linear`/`inverse`/`option`） |
| `markets[]` | 配置中声明该类型的市场标签；仅由 `--type` 选中的类型为 `[]` |
| `status`、`reason` | 该类型的 `passed`、`failed` 或 `skipped`；跳过原因为 `market_type_not_offered` |
| `position_mode`、`account_mode`、`margin_mode` | 场所报告的模式（`oneway`/`hedge`；`margin_mode` 为 `cross`/`isolated`/`mixed`）；场所未报告则省略 |
| `trade_allowed`、`withdraw_allowed`、`ip_any` | 场所报告的权限；未报告则省略（未知不是 false） |
| `clock_offset_ms` | 场所时钟减主机时钟（毫秒），在对场所时间端点的一次请求前后测得；场所没有时间端点则省略。超过 1000 毫秒会增加一条警告（新增字段，`schema_version` 仍为 3） |
| `capital_issue` | 账户在其结算币种里声明的资本（`wallet_amounts`，`accounts.<名>.wallet_amounts` 优先）大于场所报告的余额（各声明类型中最大的）时出现：`{code, message, currency, capital, balance, floor, below_floor, ledger_exists, ledger_source}`，`code` 为 `capital_exceeds_balance`，`floor` 是资本的 1/3。命令像启动一样判断：它对账户推导出的账本存储文件只做存在性检查（不打开、不加锁；内嵌账户是其 `store`，Hub 账户是 `<数据目录>/execution/<账户键哈希>/ledger.db`），`ledger_exists` 给出采用的是哪种情况。余额在 `floor` 与资本之间（`below_floor` 为 `false`）：账本不存在（`ledger_exists` 为 `false`）时该类型失败，`errors` 里有 `[capital_exceeds_balance] message`，表示创建账本的首次启动会被拒绝（Go 错误值 `account.ErrCapitalExceedsBalance`，命令行错误码 `low_funds`、`detail` 为 `capital_exceeds_balance`）；账本已存在（`ledger_exists` 为 `true`）时只是 `warnings` 里的同一条文本，类型仍通过、退出码不受影响（引擎会照常启动，一直到余额降到 `floor`）。余额低于 `floor`（`below_floor` 为 `true`）：无论账本是否存在每次启动都被拒绝，文本是 “Balance below 1/3 of wallet_amounts” 一条，不重复。要得到准确结果，必须用机器人的数据目录运行（`--datadir` 或同一份配置），或用 `--ledger-exists` 明说（`ledger_source` 为 `flag`；省略时为 `datadir`）：在另一台机器或另一个数据目录上不带该参数检查时看不到账本，按“账本不存在”处理。实盘启动里它只是警告，由账本创建时的检查决定（`ledger_exists` 恒为 `false`）（新增字段，`schema_version` 仍为 3） |
| `summary` | 与启动日志相同的一行摘要 |
| `errors[]`、`warnings[]` | 已脱敏的单行文本：配置里所有凭据值与连接串被遮蔽，不含调用栈 |

合约会话的每个市场类型：`position_policy` 是账户的 `position_mode` 设置（`oneway`、`hedge` 或 `auto`），上报的 `position_mode` 不满足它时给出 `position_issue`：`{code, message, policy, reported, switch_to, switchable}`，`code` 为 `position_mode_mismatch`、`position_mode_unsupported` 或 `position_mode_unknown`；同一文本也以 `[code] message` 出现在 `errors` 中。`switchable` 表示场所适配器可以切换该账户。

持仓模式字段的真实样例（`data` 的内容，不含 `{"version":1,"data":…}` 信封）是引擎自己的检查路径（`preflight.CheckAccounts`，与实盘启动同一实现）对离线场所替身产出的，放在源码仓库的 `entry/preflight/testdata/check_account_position_mode/`：`oneway_account.golden.json`、`hedge_account.golden.json`，以及三种问题 `position_mode_mismatch.golden.json`、`position_mode_unsupported.golden.json`、`position_mode_unknown.golden.json`。这些文件由测试 `TestCheckAccountPositionModeSamples` 逐字节比对，字段变化时测试失败，`UPDATE_GOLDEN=1 go test ./entry/preflight -run TestCheckAccountPositionModeSamples` 重新生成。命令本身没有离线模式：`bot tool check-account` 总是连场所读取账户，所以不连场所拿样例只能用这些文件，它们就是该契约的样例。

## `bot tool position-mode --json`

显式切换交易所账户的持仓模式，只在被要求时执行：`bot tool position-mode --account <名> --set oneway|hedge [--env prod|test]`。命令取账户的发送租约（与生产机器人的围栏发送器同一把，租约目录为 `execution.sender_lease_dir`，缺省 `<数据目录>/execution/leases`）：账户的机器人运行中时失败并给出 `account_in_use`，此时从机器人的 Dashboard（看板「持仓模式」）切换，由账户 owner 执行；请在机器人停止后使用。测试网（`env: test`）机器人持有的是测试网身份的租约，要互斥须带 `--env test`（或配置 `env: test`）；Hub 机器人没有场所会话与该租约，命令不能替它互斥。账户有持仓或挂单时交易所拒绝（错误 `open_positions_or_orders`），Key 无权修改给出 `no_permission`，场所不具备该能力给出 `unsupported`。切换后按账户的 `position_mode` 设置重新判定。

```json
{"version":1,"data":{"schema_version":1,"switched":[
  {"account":"main","venue":"binance","market_type":"linear","policy":"oneway","before":"hedge","after":"oneway","changed":true}
]}}
```

退出码：`0` 账户现在满足设置；`2` 仍不满足（`issue` 非空，同 `check-account`）或参数错误。

## `bot tool config-upgrade --json`

把旧配置 YAML（v0.9.x 及更早的形状）改写为当前形状。输入是文件路径，或用 `-` 读 stdin；输入文件不会被修改；`--out 文件` 把 YAML 写到文件（不能是输入文件）。

```json
{"version":1,"data":{
  "schema_version":2, "changed":true, "valid":true,
  "applied":[{"rule":"exchange-name-to-venue","from":"exchange.name","to":"markets.<label>.venue: binance"}],
  "removed":[{"key":"low_cost_action","reason":"the minimum order size comes from the instrument rule set"}],
  "review":[{"key":"stake_currency","reason":"stake_currency has 2 currencies: only the first (USDT) became base_currency ..."}],
  "notes":[{"key":"bt_compat","message":"bt_compat: v0.9 switches on ... remove the key to get the current defaults ..."}],
  "yaml":"markets:\n  crypto: ..."}}
```

| 字段 | 含义 |
| --- | --- |
| `changed` | 配置已是当前形状时为 `false`（此时 `yaml` 等于输入）；命令幂等 |
| `valid` | 升级后的 YAML 通过与 `tool validate-config` 相同的严格加载及市场/策略规则时为 `true`（时间范围等仅回测规则不计入） |
| `applied[]` | `rule`（稳定 id）、`from`（旧键路径）、`to`（新路径，非敏感标量带新值） |
| `removed[]` | 当前 schema 无对应物而被删除的键：`key`、`reason`；schema 不再声明的键以通用原因删除 |
| `review[]` | 升级器无法机械决定的事项（`key`、`reason`）；`valid` 为 false 时还列出剩余的校验问题（`key` 为字段） |
| `notes[]` | 不需要决定的说明（`key`、`message`）：升级器追加了什么、怎样撤销（`bt_compat: v0.9`：删除该键即得当前默认） |
| `yaml` | 升级后的文档。其中的取值（含凭据）与输入一致；报告字段本身不含任何取值 |

报告是确定的：同一输入每次得到逐字节相同的 YAML 与报告（键按字典序遍历；一个账户嵌套多个场所凭据时，「升级后仍无效」固定指向按账户名、场所名字典序的第一个）。有效性检查读取变量的方式见[配置](./configuration.md#凭据与环境变量)的展开策略；命令行按全部展开，嵌入宿主调用 `config.UpgradeConfig(raw, config.EnvDisabled())`。

`valid` 为 false 时退出码为 `2`（结果仍会输出）。规则 id：`env-backtest-to-dry-run`、`exchange-name-to-venue`、`exchange-items-to-venues`、`market-type-to-type`、`contract-type-to-kind`、`extra-markets-to-markets`、`stake-currency-to-base-quote`、`account-credentials-to-venue`、`pair-params-colon-shorthand`、`timeframes-to-run-timeframes`、`bt-compat-preset`；列表会增长。

## `bot tool migrate-strategy --json`

批量转换命令（见[升级指南](./upgrade_guide.md)）：参数为一个或多个目录或文件，`.go` 策略按[策略 API 迁移](./strat_api_migration.md)改写，旧配置 `.yml` 按 `config-upgrade` 的规则转换（旧回测配置追加 `bt_compat: v0.9`，`--bt-compat never` 关闭）。`--out DIR` 写到新目录并保持输入不动，`--dry-run` 只报告；`--diff`（统一 diff，仅文本输出）不能与 `--json` 同用。

```json
{"version":1,"data":{
  "schema_version":4, "dry_run":true,
  "files":[
    {"path":"strats/demo.go","kind":"strategy","status":"converted_manual","applied":8,
     "sites":[{"line":29,"new_line":41,"severity":"manual","rule":"manual","reason":"OnWsTrades: merge into OnData (ev.Role) by hand","suggest":"..."}],"notes":[]},
    {"path":"bt.yml","kind":"config","status":"converted","applied":7,
     "sites":[{"key":"kline_source","severity":"review","rule":"key-removed","reason":"reserved key that no entry read"}],
     "notes":[{"key":"bt_compat","message":"bt_compat: v0.9 switches on ... remove the key to get the current defaults ..."}]}],
  "summary":{"files":2,"converted":1,"converted_manual":1,"unchanged":0,"failed":0,"manual_sites":1,"review_sites":1},
  "needs_manual":true}}
```

| 字段 | 含义 |
| --- | --- |
| `files[]` | 每个处理的文件一项，按 `path` 排序（多个参数时带参数目录名前缀）；目录里不是 banbot 配置的 `.yml` 不出现 |
| `kind`、`status` | `strategy`/`config`；`converted`（已改写，无需人工）、`converted_manual`（含 `manual` 位置）、`unchanged`、`failed`（`error` 说明，其余文件照常转换） |
| `applied` | 该文件应用的改写条数 |
| `sites[]` | 需要注意的位置：策略为 `line`（**原文件**即转换前的行号）与 `new_line`（**转换后文件**里同一处的行号；转换会增删、移动行，两者通常不同，没有任何改写使行数变化时相等；只在转换删除了该处代码时省略，始终输出的前提是该处在转换后仍存在），配置为 `key`（键路径）；`severity` 为 `manual`（阻塞退出码）或 `review`（只需复核）；`rule`、`reason`，以及可直接替换的 `suggest`（可省略）。稳定 import 集合之外的 `pkg.Name` 以规则 `outside-stable-set` 报告；配置里被删除的键以规则 `key-removed` 报告，未知键一律出现在这里，不会静默丢弃 |
| `notes[]` | 不需要决定的说明（`key`、`message`） |
| `lint[]` | 对策略转换后源码的静态检查结果（`strat/lint`），为空时省略：`rule`、`severity`（`high`/`medium`/`low`）、`line`（**转换后**文件的行号）、`message`、`suggest`。仅作提示，不改文件也不影响退出状态。规则：`no-exit-path`（只开仓、没有任何平仓方式：买入持有桩）、`info-callback-order`（辅助周期回调里下单却没调用 `ProcessJobOrders`，订单被丢弃）、`od-chg-new`（`OdChgNew` 从不派发）、`stop-price-vs-distance`（距离选项里给了价位，或价位字段里给了距离）、`highest-includes-current`（含当前 bar 的 `Highest`/`Lowest` 窗口与当前价比较）、`constant-zero-variable`（初始化为 0 且从不更新的指标占位变量）、`pure-stop-no-bars`（纯 `Stop` 入场未设 `StopBars`） |
| `summary`、`needs_manual` | 按状态与严重程度的计数；任一文件失败或有 `manual` 位置时 `needs_manual` 为 `true`，此时退出码为 `1`，结果仍在 `data` 中 |

`schema_version` 4：`sites[].line` 在 3 及以前对 `manual` 位置是转换后文件的行号、对 `review` 位置是发现它的那一轮改写所面对的中间源码的行号，现统一为原文件行号，新增 `new_line`。

输出只含路径、规则 id、行号、键路径和固定说明，不含源码文本或配置值。路径不存在、`--diff` 与 `--json` 同用或 `--bt-compat` 取值非法时为 `invalid_arguments`（退出码 `2`）。

## `bot tool compare-orders --json`

逐单比较两个回测输出（目录或 `orders.csv`），验证转换后的策略与配置复现旧引擎的结果。订单以 `品种|入场时间|方向|入场标签#序号` 为键；出场时间/标签、周期、策略精确相等，价格与数量相对误差 1e-9，金额绝对误差 2e-6；两边都有 `detail.json` 时再比较总利润、最大回撤（1e-3 个百分点）与订单数。

```json
{"version":1,"data":{
  "schema_version":1, "equal":true, "old_orders":21, "new_orders":21,
  "only_old":[], "only_new":[], "mismatches":[], "explained":[], "unused_explanations":[],
  "old_total_profit":268.0758764, "new_total_profit":268.0758764,
  "max_diff":{"entPrice":0,"profit":1.0e-8},
  "detail":{"old_total_profit":268.07587639, "new_total_profit":268.07587639, "old_max_drawdown_pct":0.0713, "new_max_drawdown_pct":0.0713, "old_order_num":21, "new_order_num":21, "equal":true}}}
```

`mismatches[]` 为 `{key, field, old, new}`；`--explained 文件`（`[{"key","field","reason"}]`）里已记录的已知差异改列入 `explained[]`，没有匹配到任何差异的条目列入 `unused_explanations`。有差异时退出码为 `1`（结果仍在 `data` 中），相同为 `0`。

## `bot tool sdk-imports --json`

策略项目的稳定 import 集合（见[稳定导入集合](./strat_custom.md#sdk_imports)），由架构守卫强制的同一份定义生成，可据此同步白名单而不必手抄。

```json
{"version":1,"data":{"schema_version":1,"module":"github.com/banbox/banbot","packages":[
  {"import_path":"github.com/banbox/banbot/factor/research","mode":"symbols","names":["ComboSpec","Equal"],
   "symbols":[{"kind":"const","name":"Equal"},{"kind":"type","name":"ComboSpec"}]},
  {"import_path":"github.com/banbox/banta","mode":"module"}]}}
```

`mode` 为 `package`（整个导出面，列在 `symbols`）、`symbols`（只有 `names` 及所列类型的方法；数据模型包 `orm`、`orm/ormo`、`orm/fin`、`orm/catalog`，以及按符号限定的 `strat`（整包去掉引擎侧导出）、`banexg`、`banexg/errs`、`banexg/log`、`go.uber.org/zap` 与 `gonum.org/v1/gonum/optimize`（不含持有标准输出写句柄的 `Printer`/`NewPrinter`）同属此类，其他模块的包 `import_path` 为完整路径）或 `module`（由 `go.mod` 固定的其他模块）。`kind` 为 `func`、`type`、`const`、`var` 或 `method`（`Type.Method`）。包按 `import_path` 排序，符号按 kind 和名称排序。不带 `--json` 时每个包打印一行。

## `bot tool db-migrate --json`

列出一次启动会执行的 schema 步骤，不执行、不写入（`--plan`，默认）。`--apply` 执行这些步骤（含破坏性步骤），返回同一结构，`mode` 为 `"apply"`；迁移完成后，把旧 `exsymbol` 带入的品种（只有身份与上下市时间）按其代码补上基础币、计价币和结算币，数量见 `instruments_completed`。见 [Schema 保护](./database.md#schema-protection)。

```json
{"version":1,"data":{
  "schema_version":1, "mode":"plan", "applied":false, "resulting_version":13,
  "plan":{"schema_version":1, "backend":"timescaledb", "current_version":13, "target_version":15,
    "pending_versions":[14,15], "requires_migrate":true,
    "steps":[{"version":14,"seq":2,"kind":"delete","tables":["adj_factors"],"destructive":true,
      "description":"delete rows of adj_factors","statement":"DELETE FROM public.adj_factors",
      "affected_rows":42,"requires_migrate":true}]}}}
```

| 字段 | 含义 |
| --- | --- |
| `mode`、`applied`、`resulting_version` | `plan` 或 `apply`；是否执行了迁移；命令之后的 schema 版本（plan 为当前版本） |
| `instruments_completed` | `--apply` 补上币种的品种数（plan 为 0）；规则字段（tick、lot、日历等）要等第一次行情同步，见 [`tool symbols`](#目录与覆盖查询) 的 `facts_pending` |
| `plan.backend` | `timescaledb` 或 `questdb` |
| `plan.requires_migrate` | 为 `true` 时有步骤需要 `database.migrate: true`（或 `--apply`） |
| `steps[].version` | 迁移版本；`0` 表示每次启动都执行的缺失即创建环节 |
| `steps[].kind` | `create`、`alter`、`rename`、`drop`、`delete`、`truncate`、`insert`、`update`、`other` |
| `steps[].destructive` | 该步骤删除行或表，或重命名数据 |
| `steps[].affected_rows` | 被触及表的行数（条件删除时为上界）；未统计或限时内读不到时为 `null` |

失败是查询错误（退出码 `2`）：`database_unavailable`、`plan_failed`、`migration_failed`、`read_only`、`invalid_config`、`invalid_arguments`。经 `--error-format json` 时，数据库类别 `db_read_only`（只读存储上的写入）与 `db_migration_required` 退出码为 4。

## `bot version --json`

只输出编译进二进制的常量，不访问数据库、文件或网络。

```json
{"version":1,"data":{
  "schema_version":1, "version":"v1.0.0-beta.2", "ui_version":"v1.0.0-beta.2",
  "bt_feature_level":18, "wire_version":1, "exec_schema":6,
  "migrations":{"postgres":{"latest":15,"versions":[1,2,"…"]},"questdb":{"latest":9,"versions":[1,3,"…"]}},
  "go_version":"go1.26.8", "os":"darwin", "arch":"arm64",
  "build":{"module":"github.com/banbox/banbot","vcs_revision":"…","vcs_time":"…","vcs_modified":false}}}
```

`bt_feature_level` 为 `core.BtFeatureLevel`（回测能力级别，见[回测指南](./backtest.md)）；`wire_version` 为 BanIO 线协议版本（版本不同的两端互相拒绝）；`exec_schema` 为本构建读写的执行库 schema 版本；`migrations.*.versions` 为内嵌 PostgreSQL/TimescaleDB 与 QuestDB 迁移脚本的 `-- version N` 段。`build` 为 Go 工具链嵌入的 VCS 信息；`go run` 或无 VCS 信息的构建中这些字段为空/false。

## `bot tool factor-analysis --json`

`bot tool factor-analysis RUN_DIR --json` 输出单因子分析：每个策略、每个因子列、每个标签期限的 IC、Rank IC、分位收益（默认五分位），以及最高分位的换手，并给出 IC 显著性、分层回测、衰减、分组、冗余和因子收益（见[扩展字段](#扩展字段)）。它读取因子运行目录（`research --out` 或因子 `backtest --out` 的输出，按 `run-manifest.json` 定位 `events` 产物；没有清单的旧目录读 `RUN_DIR` 或 `RUN_DIR/run` 的 `events.jsonl`）里 `events.jsonl` 的 `evaluation` 事件，即运行时 `research.Evaluate` 对每个决策时点算出的截面结果，并用与 `run.json` 的 `Summary` 相同的累加器汇总，所以均值与 IR 与 `run.json` 一致。不连数据库、不重算因子。每个因子策略默认有一个以决策周期命名的标签（如 `1h`，收益期限等于决策间隔）；用 `research: {labels: []}` 关闭标签后没有评估事件，`strategies` 为空数组。不带 `StrategyID` 的旧 `events.jsonl` 按一个空 `strategy_id` 归组。

```json
{"version":1,"data":{
  "schema_version":1, "quantiles":5,
  "strategies":[{"strategy_id":"momentum","evaluations":3,"decisions":3,"columns":[{
    "column":"momentum","mean_coverage":1,
    "top_quantile_turnover":{"mean":0,"series":[{"decision_time":200,"value":0}]},
    "mean_rank_autocorrelation":1,
    "labels":[{"label":"r10","horizon_ms":10,"sections":3,"matured_sections":3,"unmatured_sections":0,
      "mean_long_short":0.08,"long_short_ir":null,
      "mean_ic":1,"mean_rank_ic":1,"ic_ir":null,"rank_ic_ir":null,
      "quantile_means":[0.015,0.035,0.055,0.075,0.095],
      "series":[{"decision_time":100,"as_of":110,"pairs":10,"ic":1,"rank_ic":1,
        "quantile_returns":[0.015,0.035,0.055,0.075,0.095],"long_short":0.08,"monotonicity":1}]}]}],
    "portfolio":[{"label":"r10","horizon_ms":10,"kind":"executable-return","mean_gross":0.0425,"mean_net":0.04175,
      "mean_one_way_turnover":0.375,
      "series":[{"decision_time":100,"as_of":115,"gross":0.045,"net":0.044,"one_way_turnover":0.5,"costs":0.001}]}],
    "correlations":{"columns":["momentum","value"],"matrix":[[1,-0.09],[-0.09,1]],"sections":[[3,3],[3,3]]}}]}}
```

| 字段 | 含义 |
| --- | --- |
| `quantiles` | 分位数，取自运行的 `research.quantiles`（2–50，默认 5）；下面所有 `quantile_means`、`quantile_returns` 与 `layers` 的分位层数都等于它 |
| `strategies[].strategy_id`、`evaluations`、`decisions` | 策略 id；评估事件数（每个决策、每个已成熟期限一条）；其中不同决策时点数 |
| `columns[].column` | 因子列（计划输出，或 `score` 组合分） |
| `mean_coverage` | 评估宇宙中因子值有效的平均占比，0–1 |
| `top_quantile_turnover` | 最高分位（因子值最高的 1/`quantiles`）相邻决策间的换手：`0` 为成员不变，`1` 为全换；`series` 从第二个决策起，`mean` 在没有前一决策时为 `null` |
| `mean_rank_autocorrelation` | 相邻决策因子值排名的平均相关；无则 `null` |
| `labels[].label`、`horizon_ms` | 标签（收益期限）名；收益期限毫秒数（早于记录该值的旧事件为 0）。同一因子列的 `labels` 按期限、名称排序，逐项的 `mean_ic` 即 IC 衰减曲线 |
| `sections`、`matured_sections`、`unmatured_sections` | 有效 IC 截面数；该期限已成熟并评估的决策数；策略已有其他期限的评估、但该期限尚未成熟的决策数。未成熟的截面只对该期限排除，不会令整份产物失败 |
| `mean_long_short`、`long_short_ir` | 多空序列（最高分位减最低分位的平均标签收益）的均值，及均值/标准差（规则同 `ic_ir`） |
| `mean_ic`、`mean_rank_ic`、`ic_ir`、`rank_ic_ir` | IC 与 Rank IC 的均值，及均值/标准差，不年化（至少 2 个截面且方差非零，否则 `null`） |
| `quantile_means` | 长度 `quantiles`，各分位标签收益在各截面上的均值；第 1 项为因子值最低的分位 |
| `portfolio[]` | 组合层面（目标权重在各标签期限上的已实现收益）：`label`、`horizon_ms`、`kind`（`executable-return` 或 `close-to-close`，后者是统计收益而非可执行收益）、`mean_gross`、`mean_net`（扣成本后）、`mean_one_way_turnover`、`series[]`（`decision_time as_of gross net one_way_turnover costs`；有非零仓位而标签未成熟可见时 `gross`/`net` 为 `null`）。从未有过仓位（没有目标权重）的标签不出现，所以无组合的运行是空数组 |
| `correlations` | 因子列两两的截面相关（Pearson）在各决策上的均值：`columns[]` 与同序的 `matrix[i][j]`（对角为 1，没有有效截面为 `null`）、`sections[i][j]`（参与均值的决策数） |
| `series[]` | 逐决策时点的截面：`decision_time`、`as_of`（标签成熟可见的时刻）、`pairs`（因子与标签都有效的标的数）、`ic`、`rank_ic`、`quantile_returns`（长度 `quantiles`）、`long_short`（最高分位减最低分位，任一分位缺失为 `null`）、`monotonicity`（分位收益与分位序号的相关） |

不可得的数值（样本不足、列为常数）是 `null`，不会写成 0。标签成熟前的决策对该期限没有截面（计入 `unmatured_sections`），多个期限各自成熟，互不影响。重叠标签（期限大于决策间隔）的截面不是独立样本，`ic_ir` 不代表统计显著性，显著性只看下面的 `ic_stats`。新增字段不提升 `schema_version`；缺少这些字段的旧事件照常分析，对应对象为 `null` 或空数组。

### 扩展字段

下面的对象都挂在已有层级上，由运行时评估事件汇总得出（`research.quantiles`、`lags`、`group` 的配置见[因子指南](./factor.md#单因子分析)）。

```json
"labels":[{"label":"16h", "...":"...",
  "ic_stats":{"samples":240,"mean":0.021,"overlap_known":true,"lag":15,"std_err":0.009,"t_stat":2.3,"p_value":0.03,
    "effective_samples":31.2,"std":0.11,"skewness":-0.2,"excess_kurtosis":0.4,"positive_share":0.58,"adjusted_p":0.09},
  "rank_ic_stats":{"...":"..."},
  "layers":{"quantiles":5,"periods":1,"decision_times":[0],"end_times":[0],
    "layers":[{"layer":"q1","gross_nav":[1.0],"net_nav":[1.0],"total_return":0.1,"sharpe":0.8,"max_drawdown":0.2}]},
  "groups":[{"group":"defi","unlabeled":false,"decisions":240,"sections":240,"mean_pairs":8.4,"share_of_pairs":0.3,
    "mean_ic":0.03,"mean_contribution":0.008}]}],
"decay":{"lag_curves":[{"label":"1h","horizon_ms":3600000,"points":[{"lag":0,"sections":200,"mean_ic":0.03,"mean_rank_ic":0.04,"retention":1}],
  "half_life":{"decisions":3.1,"ms":11160000,"rate":0.22,"r2":0.97,"points":4}}],
  "autocorrelation":[{"lag":1,"sections":239,"mean":0.9}],"autocorrelation_half_life":{"points":0,"reason":"too-few-points"},"median_decision_ms":3600000}
```

**`ic_stats`、`rank_ic_stats`**（`labels[]` 下，IC 与 Rank IC 各一份）检验“平均 IC 是否为 0”。有效 IC 截面少于 10 个时整个对象为 `null`。

| 字段 | 含义 |
| --- | --- |
| `samples`、`mean`、`std`、`positive_share` | 有效截面数；平均 IC；样本标准差（n-1）；IC 大于 0 的截面占比 |
| `overlap_known` | 事件记录了标签期限、能算出重叠时为 `true`。为 `false`（旧事件）时 `lag` 为 0，`std_err`、`t_stat`、`p_value`、`effective_samples`、`adjusted_p` 都是 `null`，不给出朴素的检验 |
| `lag` | 标签重叠阶数 `ceil(horizon / 决策间隔中位数) - 1`：之后有多少个决策的标签窗口与当前决策重叠。期限不超过决策间隔时为 0 |
| `std_err` | 均值的标准误：无重叠（`lag` 为 0）时是普通标准误；有重叠时用 Newey-West（Bartlett 权重），带宽取 `2 × (lag + 1)`，并按 `samples / (samples - 带宽)` 放大方差，使纯噪声的误报率接近名义水平。以下任一情况为 `null`（连同 `t_stat`、`p_value`、`effective_samples`）：重叠未知；IC 序列方差为 0；`samples / (lag + 1) < 10`，即序列不足 10 个互不重叠的标签窗口（此时估计偏小，会报出并不存在的显著性） |
| `t_stat`、`p_value` | `mean / std_err`；双侧 Student-t p 值，自由度：无重叠时 `samples - 1`，有重叠时 `samples / (2 × (lag + 1))` |
| `effective_samples` | `samples` 乘朴素方差与 HAC 方差之比，不超过 `samples`：这条序列相当于多少个独立决策 |
| `skewness`、`excess_kurtosis` | 偏度与超额峰度（矩估计）；序列为常数时 `null` |
| `adjusted_p` | Benjamini-Hochberg 校正后的 `p_value`（控制错误发现率）。校正族只含**本次运行**该策略的每个因子列（含 `score`）与每个标签，IC 与 Rank IC 分开校正；不含参数、策略或其他运行的试验，所以仍低估选择偏差。`p_value` 为 `null` 时也是 `null` |

**`layers`**（`labels[]` 下）是各分位组合的净值回测；没有该数据的旧事件，以及全截面始终只有一个取值的列（如 `exposure_scale`，无从排序）为 `null`。组合只在互不重叠的决策上调仓（距上次调仓至少一个标签期限），持有到该标签期末，所以逐期收益可以直接连乘。`periods` 是调仓次数，`decision_times`、`end_times` 是共同的时间轴（调仓决策与该期结束时刻），各 `layers[]` 的 `gross_nav`、`net_nav` 与之等长，每个点是该期结束后的净值（起点 1 不含在内）。

| 字段 | 含义 |
| --- | --- |
| `layers[].layer` | `q1`..`qN`（`q1` 因子值最低，各层等权满仓）与 `long_short`：最高层做多、最低层做空，各 0.5 名义（总敞口 1，所以收益是各截面 `long_short` 的**一半**），成本为两腿之和 |
| `gross_nav`、`net_nav` | 成本前、后的净值；每期成本 = 手续费率与滑点率之和（`manifest.costs`）× 双边换手 `Σ|Δw|`（单边换手的两倍） |
| `total_return` | 最终净值（扣成本）减 1 |
| `annual_return` | 按实际经过的日历时间折算；时间跨度不足 30 天、少于 2 期、净值归零时为 `null` |
| `annual_volatility`、`sharpe`、`sortino` | 按“每年期数 = 期数 / 经过年数”缩放（365 天为一年，无风险利率 0）；条件同 `annual_return`；波动为 0 时 `sharpe` 为 `null`，没有亏损期时 `sortino` 为 `null` |
| `max_drawdown`、`calmar` | 净值最大回撤（正数）；`annual_return / max_drawdown`，任一不可得或无回撤时 `null` |
| `win_rate`、`profit_loss_ratio` | 净收益为正的期占比；平均盈利 / 平均亏损绝对值，没有盈利期或亏损期时 `null` |
| `mean_turnover`、`total_cost` | 每次调仓的平均单边换手（相对漂移后的旧持仓，首次建仓为 1，`long_short` 取两腿平均）；各期成本之和（NAV 比例） |
| `missing_returns`、`empty_periods` | 没有已实现标签收益、按收益 0 持平持有的成员期数；某层没有成员而空仓的期数 |

**`groups[]`**（`labels[]` 下）只在配置了 `research.group` 时非空，每个分组一项，按名称排序，未标注组排在最后。

| 字段 | 含义 |
| --- | --- |
| `group`、`unlabeled` | 分组名；`unlabeled` 为 `true` 时是没有分组的标的合并成的一组，其 `group` 为空，不会与任何命名组混淆 |
| `decisions`、`sections` | 该组至少有一个有效配对的决策数；其中 IC 有效的决策数 |
| `mean_pairs`、`share_of_pairs` | 在场决策的平均配对数；该组配对占全部决策配对总数的比例（不在场的决策按 0 计） |
| `mean_ic`、`mean_rank_ic`、`rank_ic_ir` | 组内 IC、Rank IC 的均值及 Rank IC 的均值/标准差 |
| `mean_return` | 组内标签收益均值的均值 |
| `mean_factor_rank` | 该组成员在**全截面**因子排名中的平均位置，0 最低、1 最高，0.5 为中性：显示因子系统性偏好或回避的组 |
| `mean_contribution` | 该组对**全截面平均 IC** 的贡献，各组之和等于 `mean_ic`（精确可加）。某决策中缺席的组该次贡献按 0 计 |
| `mean_long_short` | 组内按因子值三等分，最高三分之一减最低三分之一的平均标签收益；组内配对少于 6 的决策没有该值 |

**`decay`**（因子列下）说明因子在**延迟执行**下如何衰减，没有延迟数据（未配置 `research.lags`，或决策数还不够多）时为 `null`。延迟以决策次数计，度量的是更早 `lag` 个决策时冻结的因子值对当前标签的预测力，与标签期限无关。

| 字段 | 含义 |
| --- | --- |
| `lag_curves[]` | 每个有延迟数据的标签一条：`label`、`horizon_ms`、`points[]`、`half_life` |
| `points[].lag`、`sections` | 延迟决策数（0 为不延迟，只取有延迟数据的那些决策）；该延迟下 Rank IC 有效的决策数 |
| `points[].mean_ic`、`mean_rank_ic` | 该延迟下的平均 IC、Rank IC |
| `points[].retention` | 该延迟的平均 Rank IC 除以同一批决策上延迟 0 的平均 Rank IC，所以早期没有延迟值的决策不会混入比值；基准为 0 或为空时 `null`；延迟 0 恒为 1 |
| `half_life` | 对 `retention` 随延迟的指数拟合（`ln|retention|` 对延迟做最小二乘，只用与延迟 0 同号的点，至少 3 个点，衰减率须大于 0）：`decisions`（延迟多少个决策使 Rank IC 减半，`ln2 / rate`）、`ms`（乘以决策间隔中位数，间隔未知为 `null`）、`rate`、`r2`、`points`（参与拟合的点数）。无法拟合时数值全为 `null`，`reason` 为 `too-few-points`、`no-baseline`（延迟 0 缺失或为 0）或 `no-decay`（拟合衰减率不为正）；拟合成功时没有 `reason` |
| `autocorrelation[]` | 因子值与 `lag` 个决策之前的值的平均截面排名相关（`lag`、`sections`、`mean`），延迟 0 恒为 1 |
| `autocorrelation_half_life` | 同上格式，对自相关曲线拟合 |
| `median_decision_ms` | 决策时间间隔的中位数；少于两个决策为 `null` |

**`redundancy`**（策略层）列出信息重复的因子列，**只是报告**，不会从运行或结果中删除任何列。少于两个非 `score` 因子列时为 `null`；`score` 是其他列的合成，不参与。列按 `|平均截面相关|`（`correlations`）做完全连接层次聚类：只有两簇之间每一对的相似度都不小于阈值 `threshold`（0.7）才合并，所以簇内任意两列都达到阈值；相关为 `null` 视为不相似。

| 字段 | 含义 |
| --- | --- |
| `clusters[]` | 两列及以上的簇：`columns`（按名称排序）、`max_abs_corr`、`mean_abs_corr`（簇内两两 `|相关|`）、`representative`、`representative_label`、`dropped[]` |
| `representative` | 在 `representative_label`（任一成员有 Rank IC IR 的最短期限标签）上 `|rank_ic_ir|` 最大的列，并列取名称靠前者；没有成员有 Rank IC IR 时两者为空。代表列在评估样本内选出，只是建议，须样本外确认 |
| `dropped[]` | 簇内其余列：`column`、`correlation`（与代表列的相关，保留符号）、`inverted`（相关为负，即同一信息的相反方向） |
| `independent[]` | 没有进入任何簇的列 |

**`factor_returns[]`**（策略层，每个标签一项，按期限排序）是 Fama-MacBeth 式的因子收益：每个决策把该标签的收益对**所有因子列同时**回归（各列截面 z-score，含截距），某列的斜率是“其他列不变时，暴露每高一个截面标准差的收益”。`score` 不参与。它只是样本内的描述，不是因果效应也不是预测；单因子 IC 不控制其他因子，这里控制了，所以只是另一个因子的代理的因子会有较大的 IC 与较小的因子收益。

| 字段 | 含义 |
| --- | --- |
| `label`、`horizon_ms`、`sections` | 标签；期限；回归有效的决策数 |
| `hac_lag` | HAC 滞后阶数，算法同 `ic_stats.lag`（用回归决策的时间间隔中位数） |
| `mean_instruments`、`mean_r2`、`mean_adj_r2`、`mean_intercept` | 平均样本标的数（完整样本）、平均 R²、调整 R²、截距；标签恒定时 R² 为 `null` |
| `decision_times`、`r2` | 与各因子 `returns` 对齐的时间轴与逐决策 R² |
| `factors[].factor`、`sections` | 因子列；该列被纳入回归的决策数。有效值覆盖不足有标签标的一半、截面无方差或与其他列共线的决策，该列该次为 `null`，不计入 `sections`；完整样本少于每个回归参数（含截距）3 个标的时整次回归无效 |
| `mean`、`ir`、`positive_share` | 每个标准差暴露的平均因子收益；均值/标准差；为正的决策占比 |
| `t_stat`、`p_value` | 与 `ic_stats` 相同的 HAC 检验（同样在不足 10 个互不重叠窗口、期限未知或方差为 0 时为 `null`）。**没有做多重检验校正**，不要与 `adjusted_p` 比较 |
| `returns[]` | 逐决策的因子收益，未纳入回归的决策为 `null` |


## `bot tool factor-snapshot --json`

`bot tool factor-snapshot RUN_DIR --at TIME [--column C] [--label L] [--strategy ID] [--quantiles N] --json` 查看一次决策的白盒明细：每个标的的因子值、排名、分位、目标权重及其变化，以及该决策的评估摘要。读取与 `factor-analysis` 相同的运行目录，不连数据库。`--at` 接受 10/13 位时间戳、`2006-01-02[ 15:04[:05]]`（UTC）或 RFC3339；没有恰好对应的决策时取其之前最近的一次（`exact` 为 `false`）。`--column` 默认 `score`，否则为唯一的列；`--label` 默认主标签；`--quantiles` 只在该决策没有评估事件时使用（默认 5）。

| 字段 | 含义 |
| --- | --- |
| `requested_time`、`strategies[]` | 请求时刻（毫秒）；每个在该时刻或之前有决策的策略一项，按 `strategy_id` 排序 |
| `decision_time`、`decision_time_utc`、`exact`、`previous_decision_time` | 实际选用的决策、是否恰好命中、上一次决策（首次为 `null`） |
| `column`、`columns[]`、`quantiles`、`quantiles_source` | 所看的因子列、可选列、分位数及其来源（`evaluation`、`flag`、`default`） |
| `instruments[]` | `sid`、`factor_value`、`validity`、`rank`（有效值升序，从 1 起，并列按 sid）、`quantile`（1 最低）、`weight`、`previous_weight`、`weight_change`；按分位、排名降序，无有效值的在最后 |
| `quantile_summary[]` | 每个分位的 `members`、`mean_return`（来自评估事件）、`weight_sum`、`abs_weight_sum` |
| `evaluation` | 该决策所选标签的评估：IC、Rank IC、分位收益、覆盖率、`lag_ic[]`、`groups[]`、`layers`、`performance`；标签未成熟或无评估事件时为 `null` |

`weights_available` 为 `false` 时（该决策没有权重型目标组合）权重字段为 `null`。运行产物不保存每个标的的标签收益，因此不能给出单个标的的收益贡献。`research.panel: none` 的运行没有逐标的数据，返回错误码 `no_panel`；其他错误码：`invalid_arguments`、`no_decision`、`unknown_strategy`、`unknown_column`、`ambiguous_column`、`invalid_artifact`。

## 目录与覆盖查询

`bot tool symbols`、`markets`、`calendar`、`ranges`、`sid export`、`sid verify` 的 `--json` 输出（实现为 `orm/readmodel`，兼容承诺见[数据库](./database.md#只读目录与覆盖)）。`data` 都带 `schema_version`（1）与 `backend`（`questdb`/`timescale`），列表永远是数组；顺序与游标（取上一页的 `next`，空串为末页）属于契约。查询错误码：`invalid_arguments`（含非法 `--cursor`、未配置的 `--market`、超范围的 `--limit`）、`invalid_config`、`database_unavailable`、`database_read_failed`、`not_found`、`output_failed`，均不含连接串。

| 命令 | `data` 字段 |
| --- | --- |
| `tool symbols` | `items[]`：`sid scope symbol asset kind inverse product base quote settle multiplier tick lot min_qty list_ms delist_ms expiry strike opt_type underlying_sid calendar_id tz status combined facts_pending ver names venues`，按 sid 排序；`venues[]` 是别名来源（场所原名，字母序，无则 `[]`），`scope` 的取值规则见[数据库](./database.md)；`names[]` 为 `{lang name source}`（每个语言一条，按 lang 排序，无名称为 `[]`），`--q` 也匹配名称；`total`（命中总数）、`next`；`facts_pending` 为 `true` 表示该行只有身份、上下市时间和（至多）由代码补出的币种，尚无场所品种表描述它：`tick`、`lot`、`min_qty`、`multiplier`、`calendar_id`、`tz` 未知（0 或空），等第一次行情同步补齐 |
| `tool symbols --sid N` | `instrument`：上列字段加 `margin_rate max_leverage maker taker fractional` 与 `aliases[]`（`source raw_id start_ms end_ms`）；不存在为 `not_found` |
| `tool markets` | `markets[]`（`label profile data_venue trade_venue type assets kinds quotes settles instruments rules`；`rules` 是 profile 默认层 `{name description timezone sessions[]{kind mode}}`，未知 profile 为 `null`；`mode` 是 `continuous`/`auction`/`closed`，`kind` 的 `default` 覆盖未列出的时段；profile 只给时段模式，时钟时间见 `tool calendar`）、`scopes[]`（`scope instruments assets{资产类别:数量}`）；`--tables` 时 `tables[]`（`name description timescale questdb columns[]{name type key} versioned notes`） |
| `tool calendar` | 无 `--id/--sid`：`calendars[]`（`id tz from_day to_day source updated_ms schedule`）；否则 `calendar`、`days[]`（`date half_day sessions[]{kind start_ms end_ms} breaks[]{kind start_ms end_ms}`，`breaks` 是相邻时段之间的空档，kind 为 `break`，始终为数组）；`schedule` 是模板日历的周模板 `{tz sessions[]{kind weekdays[] start end start_min end_min next_day} breaks[]{kind weekdays[] start end start_min end_min next_day}}`（`weekdays` 0 = 周日；`start`/`end` 为 `HH:MM`；break 为同 kind、同星期集合的相邻时段空档），数据商日历为 `null`、`truncated` |
| `tool ranges` | `items[]`（`sid table source timeframe has_data start_ms stop_ms segments`）、`total`、`next`；`--segments` 时 `segments[]`（`sid table timeframe start_ms stop_ms has_data`） |
| `tool sid export` | `source`（`instrument`/`registry`）、`backend`、`count`、`items[]`（`scope symbol sid`，按 scope、symbol 排序）；带 `--out` 时只返回 `count` 和 `out` |
| `tool sid verify` | `ok matched checked extra`，`conflicts[]`（`scope symbol expected actual`）、`missing[]`、`taken[]`（`scope symbol sid taken_by_scope taken_by_symbol`）；`ok` 为 false 时仍在 `data` 中输出，退出码为 `1` |

## 行情与参考数据读取

`bot tool bars`、`fx-rates`、`fin-rows`、`constituents`、`yield-curve` 的 `--json` 输出：行级只读读取，连库、不启动运行时；`data` 带 `schema_version`（1）与 `backend`，列表永远是数组，`next` 为空串表示末页，错误码同[目录与覆盖查询](#目录与覆盖查询)。`fin-rows`、`constituents`、`yield-curve` 在两种数据库（TimescaleDB、QuestDB）上结果相同。

| 命令 | `data` 字段 |
| --- | --- |
| `tool bars` | 必须 `--sid`，另需 `--timeframe`（`--factors` 除外）。默认：`sid symbol timeframe adjust anchor_ms columns[] items[]{time_ms end_ms values{}} next`（已收盘 K 线，`--start-ms/--end-ms` 半开窗口、`--limit` 1–5000、`--cursor`、`--order asc\|desc`、`--fields` 列名或 `*`、`--adjust none\|pre\|post`、`--anchor-ms`）；`--unfinished`：`unfinished{bar, stop_ms, expire_ms, fresh}` 或 `null`（只读缓存行，不重新计算）；`--coverage`：`start_ms end_ms covered[] empty[] gaps[]`（窗口，及各为 `{start_ms, stop_ms}` 的已覆盖、已检查为空、从未抓取的区段）；`--factors`：`points[]{start_ms factor share}`。`values` 保留自定义列与 NULL（`null`），不同周期按引擎规则聚合 |
| `tool fx-rates` | 必须 `--base` 与 `--quote`。默认：`pair base quote sid stored inverse_stored items[]{time_ms known_ms rate usable} next`（存储的日汇率，`--start-ms/--end-ms` 半开窗口、`--limit` 1–5000、`--cursor`；币对未存储是空页而非错误，`inverse_stored` 提示反向币对有数据）；`--engine`：`from to base items[]{at_ms ok rate source legs[]{pair inverse stored_rate known_ms rate from to}} next`，时刻取 `--at-ms`（可重复）或 `--start-ms/--end-ms/--step-ms` 网格，`source` 为 `stored`/`fixed`/`identity`/`unavailable`，`rate` 不可用时为 `null`，币对未存储时经 `--via` 指定的货币换算（缺省为配置的 `base_currency`）；口径见 `guide/multi_market.md` |
| `tool fin-rows --statement income\|balance\|cashflow\|valuation --sid N` | `statement table sid symbol as_of_ms items[]{period_end_ms period currency published_ms values{}} next`。一行是一个财期的一个发布版本；`published_ms` 是知晓时间：`--as-of-ms T` 只返回 `published_ms <= T` 的行，重述是同一 `period_end_ms` 的更晚一行，回测中读取基本面必须用它防止前视。`--pub-from-ms/--pub-to-ms`（`[from,to)`，不能与 `--as-of-ms` 同用）、`--end-from-ms/--end-to-ms`、`--period annual\|quarter\|ttm\|daily`、`--fields a,b`。`values` 按来源词典的单位与符号，未披露的字段不出现 |
| `tool constituents --group index:000300.SH` | `group at_ms total items[]{sid symbol start_ms end_ms weight} next`。`--group` 必须是规范组 id（`index:`、`sector:体系:代码`、`flag:`），裸代码为 `invalid_arguments`，库里没有的组为 `not_found`。`--at-ms T` 返回 T 时刻的成员（区间 `[start,end)`：T 时纳入即成员，T 时剔除即非成员），缺省返回全部存储区间；`end_ms` 0 为仍是成员，`weight` 无则 `null`（小数，0.05 = 5%） |
| `tool yield-curve --sid N` | `sid symbol standard_tenors[] items[]{time_ms available_ms tenors{}} next`。`sid` 是曲线品种（符号 `YC:<源>:<曲线>`，用 `tool symbols --q YC:` 查），`--start-ms/--end-ms` 半开窗口；`tenors` 为期限到收益率（小数），含全部披露的期限；`available_ms` 之前不可使用。非曲线品种为 `invalid_arguments`，品种不存在为 `not_found` |
| `tool suggest-values --sid N --profile P`（或 `--market 标签`） | 一个已存品种的建议值，由其已存元数据、profile 的规则与最新已存收盘价推出（`--timeframe` 默认 `1d`，`--asof-ms` 用该时刻前已结束的最新 bar 定价，`--lots` 默认 10，用于钱包）。`note`、`sid symbol profile kind quote settle lots`、`inputs{multiplier inverse lot_qty min_qty min_notional margin_rate price price_bar_ms price_timeframe as_of_ms facts_pending}`、`items[]{name value currency formula reason}`：`lot_notional`（一手名义 = 手量 × 乘数 × 价；反向合约为面值 / 价）、`min_order_notional`（最小下单金额与一手中较大者）、`stake_amount`（同值：既是一手又不低于最小金额的最小单）、`lot_margin`（规则集给出的一手初始保证金）、`wallet`（`lots` × `lot_margin`）。这些是建议值，不是场所限制，也不是投资建议。推不出的项 `value` 为 `null` 并给 `reason`：`no_price`（as-of 及之前没有已存 bar）、`missing_multiplier`（期货/期权行未存乘数）、`missing_lot`、`missing_margin`、`missing_input`（依赖的项没有数值），绝不猜数。品种不存在为 `not_found`，profile 或市场未知为 `invalid_arguments`。金额以计价币计（反向合约为结算币），不折算成 `base_currency` |
| `tool market-block` | 离线，不连库。由市场目录条目生成最小合法的 `markets.<标签>` 块：`--item FILE`（`tool markets --json` 的一条，`-` 读标准输入）或 `--label --profile --data --broker --type --asset --kind --quote --settle`。`data{schema_version item block yaml}`：`item` 为规范化后的条目，`block` 为块的树形，`yaml` 是可并入配置的 `markets:` 文档。数据与下单同一场所写 `venue`，否则写 `data`/`broker`；`profile` 与标签相同时省略；空过滤不输出。校验与配置加载器相同，被拒绝的条目返回 `invalid_market`，`details.issues[]{code field message severity}`。不带 `--json` 时直接输出 YAML |

## 因子会话查询

`bot factor-values` 与 `bot screen` 经与 `bot research` 相同的因子会话（权重模式、配置的存储宇宙）只读回放因子策略，不写运行目录。共用运行参数（`--config`、`--no-default`、`--datadir` 等）和 `--policy 名称`（配置里只有一个因子策略时可省略）。`--json` 输出下表的信封；错误码：`invalid_arguments`（缺参数、策略有歧义或不存在）、`invalid_expression`（`--spec` 有误）、`bounds_exceeded`（`details{bound limit got}`，`bound` 为 `sids`、`time_span` 或 `rows`）、`no_factor_policy`（配置里没有因子策略，在回放之前判定，`factor-values` 与 `screen` 一致）、`no_screen`、`no_decision`（`error.details`：`reason` 为 `from_after_asof`（`--from` 晚于 `--asof`，不进回放直接回答）、`from_not_aligned`、`incomplete_inputs`（窗口内每一步的输入 K 线都不完整，换更晚的起点没有用）或 `window_no_decision`，另有 `from_ms`、`decision_interval_ms`、`earliest_from_ms` 与 RFC 3339 的 `earliest_from`，即对齐到决策周期边界、可重试的最早起点），以及配置与数据库的分类码（`bad_config` 带 `details.reason`，如没有 `database` 段时为 `database_required`；`db_conn_failed`；`storage_backend_missing`；`io_read_failed`，见[查询信封](#查询信封)）。`--asof` 晚于已存数据（含晚于当前时间）时为 `no_decision`，不是无效时间范围。

| 命令 | `data` 字段 |
| --- | --- |
| `factor-values --spec FILE --sid N... --from T --to T` | `schema_version`（1）、`policy`、`from_ms`、`to_ms`、`sids[]`、`symbols{sid: 符号}`、`missing_sids[]`（不在策略池内）、`columns[]`、`rows[]{time_ms sid column value validity}`（决策时刻、因子列及其有效性；无效时 `value` 为 `null`）。上限：100 个 sid、区间 3660 天（默认 400，`--max-days`）、20 万行（默认 2 万，`--max-rows`），超出为 `bounds_exceeded`。回放从 `--from` 往前留一个预热段，所以值与完整运行在该决策时写出的值（回放 panel）一致；截面列仍看整个池 |
| `screen --asof T [--from T]` | `schema_version`（1）、`policy`、`as_of_ms`、`decision_time_ms`（不晚于 `--asof` 的最后一次决策，不看未来）、`steps[]{name kind expr remaining dropped invalid names[]{sid symbol}}`（`kind` 为 `candidates`、`filter`、`rank`；`invalid` 统计取值无效的品种，如未上市或已退市，过滤步会剔除它们）、`selected[]{sid symbol}`。不带 `--json` 时输出文本表。同一策略的运行在同一决策选出同一批品种（`events.jsonl` 里的 `screen-funnel` 诊断）。递归指标（`ema`）依赖回放起点：要逐位复现选股，用 `--from` 等于运行起点；缺省起点向下对齐到决策周期边界（日频为 UTC 零点） |

## 离线目录

`bot tool capabilities`、`venues`、`expr-catalog` 描述编译进二进制的事实：不读配置、不连数据库、不联网（`capabilities --coverage` 除外）。策略项目的稳定 import 集合见 [`tool sdk-imports`](#bot-tool-sdk-imports-json)。`data` 带 `schema_version`（1）。

| 命令 | `data` 字段 |
| --- | --- |
| `tool capabilities` | 无数据库：`profiles[]`（每个内置规则 profile 的 `name description timezone sessions[] capabilities{adj_factors continuous options fundamentals maturity evidence{e2e rules paper}}`），`backend` 为空串、`coverage` 为 `null`。`maturity` 由证据推出：`verified`（有真库端到端/等价测试）、`rules_verified`（只有规则取值测试）、`declared`；`evidence.paper` 是走纸面账户路径（准入、守卫、费用、账本）的测试，不改变 `maturity`，也不代表真实券商下单。`--coverage` 连接数据库后 `coverage`：`fundamentals[]`（每个报表 `statement table instruments rows first_period_end_ms last_period_end_ms last_published_ms`）、`membership{total items[]{group intervals current min_start_ms max_end_ms through_ms snapshot_ms} next}`、`fx_pairs`；`--statement income\|balance\|cashflow\|valuation` 加 `instruments{table total items[]{sid symbol rows first_ms last_ms last_published_ms} next}`，`--fx-pairs` 加同形的 `pairs`（`--cursor`、`--limit` 翻页）。聚合都在数据库内完成，表不存在按空处理 |
| `tool venues` | `venues[]`（按名称排序，列表永远是数组）：`name display_name asset_classes default_markets role modes{dry_run testnet prod} credentials host_variants capabilities verification verification_scope`。事实全部来自 banexg 注册表（`bex.Describe`、`bex.Find`）：`role` 为 `tradable`（有 `OrderTrader`）或 `data_only`；`modes.dry_run` 为有 `OHLCVFetcher`，`modes.prod` 为 `tradable`，`modes.testnet` 为 `tradable` 且构造器接受 `env: test`；`credentials` 是账户密钥块的 YAML 键（`a\|b` 表示二选一）；`default_markets` 是适配器默认加载的市场类型，不是支持保证；`host_variants` 是 `site`/`env` 可选的命名主机集；`verification` 取 `testnet_verified`、`partly_verified`、`not_verified`、`not_applicable`，`verification_scope` 说明覆盖范围。`--venue NAME`（可重复）只列指定场所，未注册为 `invalid_arguments`。不读配置、数据库和网络。bandoc「多市场」的场所目录表与它逐行相等 |
| `tool expr-catalog` | 离线（不连库）的表达式元数据，`data`：`schema_version`（1）、`functions[]{name aliases family signature doc inputs params[]{name kind} returns}`（`inputs`/`params` 为算子声明的调用形状：序列参数个数与其后的数值参数，`kind` 取 `period`、`non_negative`、`positive`、`unit_interval`、`number`；前端自行下降的形式 `mtf/ref/fin/member/group` 只有 `signature`，`inputs`/`params` 为 `null`；`returns` 恒为 `series`，条件为 1/0）、`bar_families[]{family fields[]{name type aggregation}}`（各表族的 K 线字段，类型 `float`/`int`，重采样聚合 `first/max/min/last/sum`；自定义扩展列不在内）、`fundamentals[]{statement name unit sign description}`（标准基本面字段的单位 `currency/currency_per_share/shares/ratio/multiple` 与符号 `positive/signed/outflow_negative`，与[因子指南](./factor.md#基本面字段)的表相同） |

## 导出与导入工具

这两个命令连库并写入：`market-snapshot` 写快照文件，`instrument-names import` 写品种显示名。`data` 带 `schema_version`（1）与 `backend`，错误码同[目录与覆盖查询](#目录与覆盖查询)。

| 命令 | `data` 字段 |
| --- | --- |
| `tool market-snapshot` | `venue market_type path sha256 markets pending[]`：`path` 是 BanDataDir 内的 `@` 相对路径，`sha256` 与 `markets` 描述写出的快照文件，`pending[]`（`sid key missing[]`）是主表缺事实、未写入快照的品种，永不为 `null` |
| `tool instrument-names import` | `schema_version backend source dry_run applied records written unchanged`，`problems[]`（`index code scope symbol sid lang`，不含名称）；有问题时退出码 1 且不写入（`--file` 必填，`--dry-run` 只读） |

## 进度行

`bot backtest --progress-format json` 在回测期间每行输出一个 JSON 对象。文本模式（`--prg PREFIX`，行为 `PREFIX: <比例>`）不变。

```json
{"schema_version":1,"ts":1700000000000,"phase":"listMs","done":500,"total":1000,"pct":0.5,"message":"listMs 50.0%"}
```

| 字段 | 含义 |
| --- | --- |
| `ts` | 墙钟时间，Unix 毫秒 |
| `phase` | 当前阶段（`init`、`listMs`、`run` 等） |
| `done`、`total` | 以 `total` 为单位的总进度（`total` 恒为 1000，即整个运行的千分比） |
| `pct` | `done / total`，范围 `[0, 1]`；最后一行 `pct` 为 1 |
| `message` | 简短说明 |

每秒最多输出五行；成功时最后一行（`pct` 为 1）必定输出，所以耗时很短的回测也至少有 `init` 与最后一行两行，`pct` 不递减。`--separate` 逐策略回测时，各策略的进度按顺序映射到整个运行的 `[0, 1]`。`--progress-fd N` 选择描述符（默认 `1`，即 stdout；`2` 为 stderr；其他值必须是已打开的继承描述符，否则命令以 `invalid_arguments` 失败）。日志同样写入 stdout，需要干净通道的调用方应额外传一个管道（如 `3>progress.pipe` 配合 `--progress-fd 3`）。目前只有时序回测输出进度。

## 致命错误行

使用 `--error-format json`（根级持久参数，可放在子命令之前或之后：`banbot --error-format json tool validate-config` 与 `banbot tool validate-config --error-format json` 等价；`--progress-format json` 与环境变量 `BANBOT_ERROR_FORMAT=json` 同样开启）时，失败的命令向 stderr 写一行并以分类退出码结束：

```json
{"schema_version":1,"code":"bad_config","message":"env must be one of prod, test, dry_run, got \"x\"","detail":"enum_invalid","field":"env"}
```

`code` 稳定。失败属于配置问题时附带 `detail` 与 `field`：即上文第一个问题的规则码与字段路径。`message` 为单行、不含调用栈、连接串已遮蔽。日志写入 stdout（及 `--logfile`），因此 stderr 上只有这一个 JSON 对象；若同时打印 panic 栈，取**最后一个** JSON 行。不使用 JSON 模式时按 `Error: …` 输出，退出码为 `1`。

| 退出码 | 含义 | 错误码 |
| --- | --- | --- |
| 0 | 成功 | |
| 1 | 内部或未分类失败 | `internal_error`、`command_failed`、`out_of_resource`、`cache_error`、`codec_error` |
| 2 | 命令行无效，或 `--json` 查询失败 | `invalid_arguments`、`query_failed` 及各命令自己的查询码 |
| 3 | 配置或输入值无效 | `bad_config`、`invalid_path`、`invalid_timeframe`、`invalid_symbol`、`invalid_bars`、`invalid_addr`、`invalid_cost`、`invalid_param`、`invalid_data`、`not_supported`、`data_not_found`、`registration_change_refused` |
| 4 | 数据库失败，或运行所需的库内数据缺失 | `db_backend`、`db_not_found`、`db_conflict`、`db_not_visible`、`db_schema`、`db_read_only`、`db_migration_required`、`db_conn_failed`、`db_read_failed`、`db_exec_failed`、`db_unique_violation`、`facts_missing` |
| 5 | 网络或交易所远端失败 | `net_error`、`net_timeout`、`remote_error`、`rate_limited` |
| 6 | 文件系统失败 | `io_read_failed`、`io_write_failed`、`eof` |
| 7 | 已取消或超时 | `canceled`、`timeout`、`db_canceled` |
| 8 | 凭据被拒绝 | `auth_failed` |
| 9 | 交易或风控条件 | `liquidation`、`low_funds`、`low_amount`、`exchange_not_ready`、`order_rejected` |
| 10 | 本机存储后端未安装（运维动作，重试无效；与可重试的数据库失败分开） | `storage_backend_missing` |

`--json` 查询失败时，上表“退出码 4/3/6…”的分类码仍以退出码 2 结束（见[查询信封](#查询信封)）。

数据库码先按 `orm.DBError` 的 kind 判定（`db_migration_required` 也用于库里完全没有 banbot schema 且 `database.auto_create` 关闭（需要 `tool db-migrate --apply` 或开启 `auto_create`）；`db_not_visible` 指 QuestDB 写入后在截止前读不到：写入仍可能落地，不要据此做破坏性重试），再按失败的数值错误码判定。`command_failed` 保留命令自己选择的退出码。

数值错误码包括 banbot 自己的和交易所适配层（banexg）的，每一个都对应上表的一个码：

| 错误码 | 何时出现 |
| --- | --- |
| `facts_missing` | 库内品种主表缺少运行需要的事实（行仍为 `facts_pending`），消息逐项列出缺口；补齐主表或提供 `market_snapshot` 后重试 |
| `storage_backend_missing` | 本机 QuestDB 既未运行也未安装；消息写明缺什么与要执行的命令（`bot tool install-questdb`）。banbot 不会自行安装软件 |
| `invalid_param` | 参数缺失或取值无效（含只读查询的游标、范围等参数） |
| `invalid_data` | 输入数据内容无效 |
| `not_supported` | 请求的功能、市场类型或沙盒环境不被支持 |
| `data_not_found` | 请求的数据不存在 |
| `rate_limited` | 交易所限频或临时封禁 |
| `order_rejected` | 交易所拒绝订单操作（找不到订单、风控限额、只减仓、精度、杠杆等） |
| `invalid_path` | 路径无效，或路径越出数据目录 |

以运行期错误码（`internal_error`）包裹的取消会报 `canceled`。运行计划规则的拒绝（如实盘不支持的 `env`）报 `bad_config`，`detail` 为规则名（如 `live_env`）。
