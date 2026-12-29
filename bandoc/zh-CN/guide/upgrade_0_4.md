---
title: "从 v0.9.x 升级到 v1.0"
---

v1.0 把 banbot 从“一个交易所、一种市场”改为同时运行多个市场（加密货币、股票、期货、外汇等）。配置、策略 API、数据库表和接口载荷都有不兼容的变化。本页按升级时会遇到的顺序列出这些变化，并在最后给出检查清单。

新模型的完整说明见[多市场配置](./multi_market.md)、[配置指南](./configuration.md)、[数据库](./database.md)和[复权](./adjustment.md)。

## 配置 {#config}

配置加载只读，不会自动改写旧文件。仍含旧键的配置在加载时直接报错，错误信息给出替代写法。`bot tool config-upgrade old.yml --out new.yml` 按本节的规则生成新文件并列出需要人工决定的条目，用法见[升级指南](./upgrade_guide.md)；下面各小节说明它做的改写，也可据此手动修改。

### 被拒绝的旧键

下列根键出现即报错，格式为 `` `<键>` is no longer a configuration key: <提示> ``。一份配置含多个旧键时，每次只报按字母序最靠前的一个。

| 旧键 | 报错提示 | 当前写法 |
| --- | --- | --- |
| `exchange` | declare venues under `markets` (e.g. `markets: {crypto: {venue: binance, type: linear}}`) and their options under `venues.<id>` | `exchange.name` 写成 `markets.<标签>.venue`（或 `data` 加可选的 `broker`）；`exchange.<名称>.*` 下的场所参数移到 `venues.<场所 id>.*` |
| `market_type` | set `type` on the market entry under `markets` | `markets.<标签>.type` |
| `contract_type` | set `kind` (perp / future / option) on the market entry under `markets` | `markets.<标签>.kind`，取值 `spot`、`perp`、`future`、`option`；原来的 `swap` 写成 `perp` |
| `extra_markets` | declare one entry per market under `markets` | 在 `markets` 下为每个市场各写一项 |
| `stake_currency` | set `base_currency`, and `quote` on the market entry under `markets` | 根 `base_currency`（一种货币）与 `markets.<标签>.quote`（计价币过滤） |

### 账户凭据

凭据不再嵌套在场所名下面。旧写法 `accounts.<账户>.<场所>.{prod,test}` 报错：

```text
accounts.user1.binance: credentials are no longer nested under the venue name; write `venue: binance` with `prod`/`test` beside it
```

当前写法是 `accounts.<账户>.venue` 加并列的 `prod`、`test`。所有市场只有一个下单场所时 `venue` 可省略；有多个下单场所时，带凭据的账户必须写 `venue`。

### 新的必填项

- `markets` 必填，缺少时报 `` `markets` is required: declare at least one market, e.g. `markets: {crypto: {venue: binance, type: linear}}` ``。标签须匹配 `^[a-z][a-z0-9_]*$`；标签不是内置规则 profile 名时必须写 `profile`。
- `base_currency`：单笔金额、钱包与账户权益的货币。省略时只有各市场 `quote` 的首个值恰为同一种货币才能推导，否则报 `` `base_currency` is required: ... ``。
- `fx_rates`（可选）：没有行情可换算的货币对的固定汇率。

### 改写示例

旧配置中的这些键：

| 旧配置 | 值 |
| --- | --- |
| `exchange.name` | `binance` |
| `exchange.binance.fees.linear` | `{taker: 0.0005, maker: 0.0002}` |
| `market_type` | `linear` |
| `contract_type` | `swap` |
| `stake_currency` | `[USDT]` |
| `accounts.user1.binance.prod` | `{api_key: vvv, api_secret: vvv}` |

改写为：

```yaml
markets:
  crypto:
    venue: binance
    type: linear
    kind: perp
    quote: USDT
venues:
  binance:
    fees:
      linear: {taker: 0.0005, maker: 0.0002}
base_currency: USDT
stake_amount: 100
wallet_amounts: {USDT: 10000}
run_timeframes: [1h]
run_policy:
  - name: Demo
pairs: ['BTC/USDT:USDT']
accounts:
  user1:
    venue: binance
    prod: {api_key: vvv, api_secret: vvv}
    test: {api_key: vvv, api_secret: vvv}
```

原来用 `extra_markets` 同时加载的市场，各写成一个市场项，策略用 `run_policy[].markets` 选择运行的市场：

```yaml
markets:
  spot:
    profile: crypto
    venue: binance
    type: spot
    quote: USDT
  perp:
    profile: crypto
    venue: binance
    type: linear
    kind: perp
    quote: USDT
base_currency: USDT
run_timeframes: [1h]
run_policy:
  - name: Demo
    markets: [perp]
pairs: ['perp@BTC/USDT:USDT']
```

其余配置键（`stake_amount`、`wallet_amounts`、`run_policy`、`pairs`、`pairlists`、`database`、`api_server`、`rpc_channels` 等）保持原位。`stake_amount` 等金额现在是 `base_currency` 的金额。

## 策略 API {#strategy}

本节只列品种对象、sid 键、全局函数与下单语义的变化。`TradeStrat` 的 `Spec`/`Handlers` 拆分、`OnData` 入口、选项式 `Enter/Exit` 等逐行改写见[策略 API 迁移](./strat_api_migration.md)。

### 品种对象

| 旧 | 当前 |
| --- | --- |
| `StratJob.Symbol`（`*orm.ExSymbol`） | `StratJob.Ins`（`*orm.Instrument`） |
| `ExSymbol.ID` | `Instrument.ID`（sid） |
| `ExSymbol.Symbol` | `Instrument.Symbol` |
| `ExSymbol.Exchange`、`ExSymbol.ExgReal` | `Instrument.Scope`（品种的上市范围） |
| `ExSymbol.Market`（spot/linear/inverse/option） | `Instrument.Asset`、`Instrument.Kind`、`Instrument.Inverse`，以及 `Quote`、`Settle` 等 |

`orm.ExSymbol` 类型及 `orm.GetExSymbol`、`orm.GetExSymbolCur`、`orm.GetSymbolByID` 等包级函数不再存在。品种通过运行时的 `catalog.Catalog` 查找：`BySID(sid)`、`Lookup(symbol, market...)`、`Resolve(symbol)`。

### 按 sid 建键

原来以品种代码字符串为键的接口改为以 sid（`int32`）为键：

| 接口 | 旧 | 当前 |
| --- | --- | --- |
| `strat.Warms` | `map[string]map[string]int` | `map[int32]map[string]int` |
| `TradeStrat.OnBatchInfos` 的 `jobs` | `map[string]*JobEnv` | `map[int32]*JobEnv`；`JobEnv` 增加 `Sid` |

同一代码出现在两个市场时是两个品种、两个 sid、两个任务。参考订阅 `s.Feeds().Ref(symbol, tf)` 的 symbol 可写成 `label@symbol` 以指定市场。

### 包级全局与门面函数

以下包级状态和函数已删除，策略代码不能再依赖进程级的“当前交易所/市场”：

- `core.ExgName`、`core.Market`、`core.IsContract`、`core.ContractType`、`core.MinStakeAmount`。
- `config` 包的配置全局变量（如 `config.Accounts`、`config.Pairs`、`config.StakeCurrency`）与 `config.GetStakeAmount`、`config.GetAccLeverage`。
- `strat.GetJobs`、`strat.GetInfoJobs`、`strat.GetEnv` 等包级访问函数；对应状态由运行时的 `strat.State` 持有。
- `biz.GetWallets`、`biz.GetOdMgr`、`biz.GetAllOdMgr`。

在策略回调里改用任务自身的方法：`s.Ins` 取品种，`s.Facts().Rules()` 取规则（`ShortAllowed`、`AdjustableLeverage` 等），`s.Facts().Cal()`、`s.Facts().TradingDay()`、`s.Facts().IsOpen()` 取日历，`s.Facts().Exposure()` 取账本持仓。用法见[自定义策略](./strat_custom.md#multi_market)。

### 下单

- `strat.Notional` 是 `base_currency` 金额，框架按汇率、乘数和手数换算数量。
- 全局最小下单金额已取消，原来的 `legal cost must >= ...` 错误不再出现。最小下单量由品种规则集决定，不足时订单被拒（`below_lot`、`below_min_qty`、`below_min_notional`、`rounds_to_zero`）。
- 能否做空由 `s.Facts().Rules().ShortAllowed` 决定，不再按“现货市场”判断。
- `strat.Leverage` 只在规则集允许调整杠杆的品种上生效。
- 被规则集或账本拒绝的请求不再让 `Enter` 返回错误：`Enter` 返回 `nil`，拒绝原因以 `EvtOrderRejected` 事件投递给新增的 `TradeStrat.OnEvent` 回调（`evt.Reject.Reason`），并计入报告的 `rejectCounts`。只靠返回值判断下单失败的代码需要补上 `OnEvent`。

```go
OnEvent: func(s *strat.StratJob, evt *strat.Event) {
    if evt.Kind == strat.EvtOrderRejected {
        log.Warn("order rejected", zap.String("reason", evt.Reject.Reason))
    }
},
```

## 数据库 {#database}

`database.auto_create: true` 时，新版本首次连接数据库会执行迁移；每个版本步骤成功后才记录到 `schema_migrations`，失败的步骤下次启动重试。`auto_create: false` 时不执行任何迁移，需要先用开启它的实例完成升级。删除、丢弃或重命名既有数据的步骤（见[回退升级](#rollback)）会让启动停下，直到用 `database.migrate: true` 或 `banbot tool db-migrate --apply` 明确同意；先用 `banbot tool db-migrate --plan --json` 查看这些步骤及其行数。迁移只有升级方向，升级前请备份数据库。

### K 线表

| 项目 | 迁移行为 |
| --- | --- |
| `kline_<周期>` 表 | 原地改名为 `bar_crypto_<周期>`，数据不重写、不回填 |
| 覆盖范围记录 | `sranges`（TimescaleDB）/ `sranges_q`（QuestDB）中的表名随之改写 |
| 其他行情表 | `bar_stock_<周期>`、`bar_future_<周期>` 等按品种族在启动时自动创建，初始为空 |

目标表已存在时的处理：

- 目标表为空：删除空表后改名。
- 目标表有数据：迁移中止，不删除任何表。TimescaleDB 报 `cannot migrate kline_<周期>: bar_crypto_<周期> already exists and holds rows`；QuestDB 报 `bar_crypto_<周期> already exists and holds rows of N instruments: merge or remove it manually`。需要手动合并或移除其中一张表后重新启动。

QuestDB 的改名需要独占这些表：其他 banbot 进程正在使用时报 `table ... is in use by another process`。改名后要等到新表按品种的行数与原表一致才算成功，超时则该步骤不记录，下次启动重试。TimescaleDB 的改名在一个事务内完成。

### 品种表

| 项目 | 迁移行为 |
| --- | --- |
| `exsymbol`（TimescaleDB）/ `exsymbol_q`（QuestDB） | 行被复制到 `instrument`（及 `instrument_ver`）/ `instrument_q`，sid 保持不变，已存序列仍归属原品种。旧表保留在库中，不删除，新版本不再读写它 |
| 复制时的字段映射 | `scope` 取 `exg_real`，为空时取 `exchange`（有意如此：品种身份与接入场所无关；旧 `exchange` 保留为 `symbol_alias` 别名行，读模型的 `venues[]` 给出它）；`asset` 为 `crypto`；`kind` 由旧 `market` 得出：`option` → `option`，`linear`/`inverse` → `perp`，其余 → `spot`；`inverse` 为 `market = inverse` |
| 别名 | 每个旧品种在 `symbol_alias` / `symbol_alias_q` 写入一条 `(exchange, symbol) → sid` |
| 货币与规则字段 | 复制的行不含计价币、结算币、手数等信息。`banbot tool db-migrate --apply` 会立即按品种代码补上基础币、计价币和结算币（`tool symbols` 因此不再返回空币种）；tick、lot 等规则字段需要场所品种表，在升级后第一次运行（回测、`kline down`、实盘均可）加载它时自动补齐并写成新版本，补齐前 `tool symbols` 的 `facts_pending` 为 `true`，之后可离线回测；交易所已下架、品种表里不再出现的品种只从代码补出基础币、计价币和结算币，下架时间保留，可继续回放已存历史 |

### 复权因子与日历

| 表 | 迁移行为 |
| --- | --- |
| `adj_factors` / `adj_factors_q` | 增加 `share` 列并清空全部行。旧行保存的是相邻区段之间的比例，新读法使用累计因子，不能混用；因子在下一次同步时重建，见[复权](./adjustment.md)和[公司行为](./corp_actions.md) |
| `corp_action` / `corp_action_q` | 新建 |
| `calendars` / `calendars_q` | 删除。交易日历改存 `calendar_day`、`calendar_cov`（QuestDB 为 `calendar_day_q`、`calendar_cov_q`），见[交易日历与时段](./calendar_sessions.md)。`tool load-cal` 命令已移除 |

基本面、成分、汇率等参考数据表不走版本迁移，由各自的建表步骤在 schema 初始化时创建，见[基本面数据](./fundamentals.md)。

K 线库中存的始终是未复权的原始价，复权在读取时进行，`markets.<标签>.adjust` 默认 `pre`。

### 回退升级 {#rollback}

迁移只有升级方向，最稳妥的回退是升级前的备份。没有备份时，`scripts/db_rollback_0_4.sh` 可为旧版二进制（v0.9.x）撤销下表的结构变更。停掉新版后运行，数据库 URL 放在 `BANBOT_DB_URL`；不带 `--apply` 只打印 SQL：

```bash
export BANBOT_DB_URL='postgresql://...'
scripts/db_rollback_0_4.sh --backend timescale            # 打印 SQL
scripts/db_rollback_0_4.sh --backend timescale --apply --reset-adj-factors
banbot kline adj-calc --pairs BTC/USDT,ETH/USDT           # 用旧版二进制重建复权因子
```

| 步骤（TimescaleDB 版本 / QuestDB 版本） | 升级的影响 | 回退 |
| --- | --- | --- |
| K 线表（13 / 8） | `kline_<tf>` 改名为 `bar_crypto_<tf>`，`sranges` / `sranges_q` 同步改写 | 脚本改回表名并改写 `sranges` / `sranges_q`；QuestDB 等待改写可见后才继续 |
| `DROP TABLE calendars` / `calendars_q`（12 / 7） | 旧日历区间表被删除 | 脚本重建空表，由旧版重新填充；要旧数据只能恢复备份 |
| `DELETE FROM adj_factors` / `TRUNCATE adj_factors_q`（14 / 9） | 复权因子全部清除（属派生数据），新增 `share` 列 | 数据库里无法恢复旧行；`--reset-adj-factors` 清除新版写入的累计因子（旧版会把它们当作比值）。用旧版二进制重建：`banbot kline adj-calc --pairs <symbols>`。`share` 列保留，无害 |
| 删除 `exsymbol_sid_seq`（15，TimescaleDB） | `exsymbol.id` 没有默认值 | 脚本重建序列与默认值，并推进到 `exsymbol` 与 `instrument` 的最大 sid 之后 |
| 品种表（11 / 6）、日历表（10）、`corp_action`（14 / 9） | 新表 | 保留，旧版忽略 |
| `schema_migrations` | TimescaleDB 9 / QuestDB 5 以上的标记 | 移除（QuestDB 重建该表，复制后行数一致才删除旧表），之后再升级会重新执行这些步骤 |

新版登记了旧目录不认识的品种时，脚本拒绝执行（退出码 3），因为旧版找不到它们的序列；请恢复备份或加 `--force`。升级后写入新表的数据（新品种、公司行为、日历）不会带回旧表。

## 接口与命令行 {#payloads}

### 品种标识

Web 接口载荷中，品种统一用 `sid`、`symbol`、`scope`、`asset`、`kind`、`market`、`venue` 描述：

| 旧字段 | 当前字段 |
| --- | --- |
| `id` | `sid` |
| `exchange` | `venue`（品种所在市场的行情场所 id） |
| `exg_real` | `scope`（品种的上市范围，总是给出） |
| `market`（市场类型 spot/linear/…） | `market` 含义改为市场标签；品种不属于任何市场时为空 |
| 无 | `asset`、`kind` |

### K 线接口

| 接口 | 变化 |
| --- | --- |
| `GET .../symbols` | 新增可选查询参数 `market`（标签）；返回项的 `exchange` 改为 `venue`，`market` 为标签，新增 `sid`、`scope`、`asset`、`kind` |
| `GET .../hist`、`GET .../order_excursion` | 查询参数 `exchange` 删除；新增 `sid` 与 `market`（标签）；给出 `sid` 时 `symbol` 可省略 |
| K 线 WebSocket 的 `subscribe` / `unsubscribe` | 消息的 `exchange` 删除；新增 `sid`、`market`（标签）。推送帧统一为 `{topic:"series",data:{series,secs,upd}}`，原 `{a,series,secs,upd}` 不再使用 |

需要单一市场的请求在多市场运行时不指定市场会返回 400（`... works on one market, this runtime has N (...): name the market`）。

### 开发端与实盘端

| 接口 | 变化 |
| --- | --- |
| `GET /api/dev/symbols` | 查询参数 `exchange` 与市场类型改为 `market`（标签，可选） |
| `GET /api/dev/symbol_info`、`/symbol_gaps`、`/symbol_data`、`/series_ranges` | 查询参数 `exchange`、`market` 删除，品种由 sid 确定 |
| `POST /api/dev/data_tools` | 请求体的 `exchange`、`exgReal` 删除；`market` 由市场类型改为市场标签 |
| 导出配置 YAML（`klines`、`adj_factors`、`calendars`） | `exchange`、`exg_real` 删除，改用 `venue`；仍写旧键的文件会被拒绝 |
| 运行数据计划请求的 `market_universe` | 元素的 `exchange`、`exg_real` 删除，改用 `venue`；`market` 为市场标签（旧键被严格解码拒绝，`market_universe_sha256` 随之变化） |
| 实盘 `GET balance`、`POST refresh_wallet` | `items` 按币种一行（模拟账户与 execution 账户取自账本），新增 `frozen`、`unsettled`、`receivable`、`rate`；`total_fiat` 缺汇率时为 0 |
| 实盘 `GET account_snapshot`（MCP `get_account_snapshot`，新增） | 每币种现金（`total`/`free`/`frozen`/`unsettled`/`receivable`/`margin`/`unrealized`/`rate`/`total_base`）与每品种持仓（多空 `qty`/`sellable`/`today`/`yesterday`/`avg_price`，`mark`、`value_base`），缺标记价或汇率的值为 null |
| `POST /api/dev/bt_data_draft` | 请求体的 `exchange`、`market` 删除；生成的配置写 `run_policy[0].markets` |
| 实盘登录响应、`statistics` | 原来的 `exchange`、`market` 改为 `markets` 数组，元素为 `{label, profile, data_venue, trade_venue, type}` |
| 设置向导的字段键 | `exchange.name` → `market.venue`，`market_type` → `market.type`，`stake_currency` → `base_currency`，新增 `market.label`、`account.venue` |

### 命令行

- `tool load-cal`（`load_cal`）已移除。
- `series` 下新增 `fin-down`（下载基本面）与 `ref-sync`（同步成分、汇率、收益率曲线、隔夜利率、债券条款）。
- 数据工具的 `--exchange`、`--exg-real`、`--adj` 等参数名不变。

## 行为变化 {#behaviour}

- **记账**：回测和无场所的模拟账户由账本记账，现金、持仓、费用与保证金都以它为准，规则来自品种所属市场的规则集。`account.VenueBalances` 只是账户资金的只读视图，原来的记账方法（`EnterOd`、`ExitOd`、`ConfirmOdEnter`、`ConfirmOdExit` 等）已删除。见[回测指南](./backtest.md#记账模型)。
- **货币**：金额以 `base_currency` 表示并按汇率换算；缺汇率的订单以 `fx_unavailable` 被拒，估值和报告把该货币标为不可用，不按 0 或 1 处理。
- **手续费**：按佣金、印花税、过户费、交易所费等分项记录在订单的 `Info.Ledger`。
- **交易日**：报告分组、实盘“今日”和年化因子按品种的交易日历计算；加密货币的结果与按 UTC 日计算相同。见[报告](./reports.md)。
- **报告字段**：`detail.json` 新增 `annualDays`、`annualDaysSource`、`fxUnavailable`、`rejectCounts`、`dailyReturns`、`feeBreakdown`，以及有品种低于 K 线质量阈值时的 `tfScoreMisses`，含义见[报告](./reports.md)。
- **`low_cost_action`**：该键已删除，写入会被拒绝；最小下单量由品种规则集决定。
- **稀疏零成交桶**：大周期里只要有源 K 线就输出一根，即使全部零成交、源 K 线很少（v0.9.7 在源数量不足 20% 且零成交时丢弃）。非存储周期（4h、3d 等）、实盘重采样和 `BuildOHLCV` 的结果可能比 v0.9.7 多出开高低收相同或仅随报价变化的零量 bar。

## 升级检查清单 {#checklist}

1. 备份数据库与数据目录。迁移只有升级方向，回退靠备份或[回退脚本](#rollback)。
2. 停止使用同一数据库的全部旧版进程（爬虫、机器人、开发 Web、MCP 实例），再启动新版本；爬虫与机器人使用同一版本。
3. 改写配置（`bot tool migrate-strategy`，同时转换策略与配置，见[升级指南](./upgrade_guide.md)；单个配置也可用 `bot tool config-upgrade`）：删除 `exchange`、`market_type`、`contract_type`、`extra_markets`、`stake_currency`，增加 `markets`、`venues`、`base_currency`；把账户凭据改为 `venue` 加 `prod`/`test`。
4. 修改策略代码（第 3 步的同一条命令已转换；处理它列出的 `manual` 位置）：`s.Symbol` 改为 `s.Ins`；`Warms` 与 `OnBatchInfos` 改为 sid 键；移除对已删除的包级全局和函数的引用；需要感知拒单时实现 `OnEvent`。重新编译。
5. 运行 `banbot tool db-migrate --plan --json` 查看破坏性步骤；确认 `database.auto_create: true` 并设置 `database.migrate: true`（或运行 `banbot tool db-migrate --apply`），再用新版本运行一次会连接数据库的命令（如回测）。QuestDB 每改名一张 K 线表输出一条 `bar table migrated` 日志。迁移报错时按错误信息处理后重新启动，未完成的步骤会重试。
6. 启动行情同步，使迁移过来的品种补全货币与规则信息、复权因子重建；需要基本面或汇率时运行 `series fin-down`、`series ref-sync`。
7. 调用接口的外部程序按[接口与命令行](#payloads)调整字段：`exchange`/`exg_real` 改为 `venue`/`scope`，`market` 传市场标签，尽量用 `sid` 指定品种。
8. 用同一区间重跑一次回测并核对报告：检查 `rejectCounts`、`fxUnavailable` 是否符合预期。实盘账户启动后核对订单列表与持仓。
