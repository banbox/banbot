---
title: "多市场配置"
---

一个 banbot 运行实例可以同时研究和交易多个市场：加密货币、美股、港股、A 股、期货、外汇、债券。市场完全由配置声明，策略代码不写市场分支；本页按任务说明如何声明市场、行情与下单场所、账户、基准货币，以及如何只改配置把同一个策略切换到另一个市场。

`markets` 各键的完整说明、默认值规则与校验错误表见[配置：市场、场所与账户](./configuration.md#市场、场所与账户)，本页不重复键表。

## 三个概念

| 概念 | 配置位置 | 含义 |
| --- | --- | --- |
| 市场 | `markets.<标签>` | 一组品种加上它们的规则与日历。标签由你取名，须匹配 `^[a-z][a-z0-9_]*$` |
| 场所 | `venue` / `data` / `broker`，参数在 `venues.<场所 id>` | banexg 注册的数据源或交易通道，如 `binance`、`tushare`、`eodhd`、`longbridge` |
| 账户 | `accounts.<账户名>` | 绑定到一个下单场所的一组凭据；没有凭据的账户是纸面账户 |

没有"当前交易所"或"主市场"：所有市场地位相同，按标签字典序处理。每个市场通过 `profile` 选用一个内置规则 profile（手数、T+N、费用、保证金，见[交易规则](./trading_rules.md)），品种的交易日历由行情场所的元数据决定（见[交易日历与时段](./calendar_sessions.md)）。

## 声明一个市场

一个市场回答四个问题：行情从哪里读、订单发往哪里、用哪个规则 profile、包含场所的哪些品种。按行情与下单的关系有三种写法。

### 行情与下单是同一个场所

用 `venue` 简写。加密货币交易所通常是这种形态：

```yaml
name: crypto_perp
env: dry_run
markets:
  crypto:  # 标签即内置 profile crypto
    venue: binance  # 行情与下单同一场所
    type: linear
    kind: perp
    quote: USDT
venues:
  binance:
    fees:
      linear: {taker: 0.0005, maker: 0.0002}
base_currency: USDT  # 可省略：由 quote 推导
leverage: 2
stake_amount: 100
wallet_amounts: {USDT: 10000}
time_start: "20240101"
time_end: "20250101"
run_timeframes: [1h]
run_policy:
  - name: Demo
pairs: [BTC, 'ETH/USDT:USDT']  # BTC 按 quote 展开为 BTC/USDT:USDT
accounts:
  main:  # 只有一个下单场所，venue 可省略
    prod: {api_key: vvv, api_secret: vvv}
    test: {api_key: vvv, api_secret: vvv}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

### 行情场所与下单场所分开

股票等市场的行情源与券商通常是两家：`data` 写行情与参考数据场所（须能提供 K 线），`broker` 写下单场所（须支持交易）。`venue` 不能与 `data`/`broker` 同时写。

```yaml
name: us_live
env: prod
markets:
  us_stock:  # 标签即内置 profile us_stock
    data: eodhd
    broker: longbridge
    asset: [stock, etf]
venues:
  eodhd:
    api_key: your-eodhd-token
base_currency: USD
stake_amount: 2000
run_timeframes: [1d]
run_policy:
  - name: Demo
pairs: [AAPL.US, MSFT.US]
accounts:
  main:
    venue: longbridge  # 须是某个市场的 broker
    prod: {api_key: vvv, api_secret: vvv, token: vvv}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

行情场所的令牌写在 `venues.<场所 id>`（如 `api_key`），下单凭据写在 `accounts`。各场所需要的凭据字段与额外参数以 banexg 对应场所的说明为准。

### 只研究、不下单的市场

省略 `broker`（只写 `data`）的市场只能研究和回测：它可以被策略订阅、回测、作为参考行情，但没有下单场所，实盘下单会得到 `market <标签> has no broker: ... can only be researched and backtested`。此时不能给账户写 `venue`。

```yaml
name: ashare_research
env: dry_run
markets:
  cn_stock:  # 标签即内置 profile cn_stock
    data: tushare
    asset: stock
venues:
  tushare:
    api_key: your-tushare-token  # 行情场所的令牌
base_currency: CNY
stake_amount: 20000
wallet_amounts: {CNY: 1000000}
time_start: "20220101"
time_end: "20250101"
run_timeframes: [1d]
run_policy:
  - name: Demo
pairs: [600519.SH, 000001.SZ]
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

### 标签与 profile

标签本身是内置 profile 名（`bond`、`cn_future`、`cn_stock`、`crypto`、`forex`、`hk_stock`、`us_future`、`us_stock`）时 `profile` 可省略；取其他名字时必须写 `profile`。同一个 profile 可以被多个市场使用：

```yaml
markets:
  us:
    profile: us_stock
    data: eodhd
    asset: [stock, etf]
  hk:
    profile: hk_stock
    data: eodhd
    asset: stock
```

`type`、`asset`、`kind`、`quote`、`settle` 用来从场所的品种中筛出属于本市场的部分，为空表示不限制。

### 生成块与建议值

`bot tool markets --json` 把已配置的市场列为目录条目。`bot tool market-block --item item.json --json`（或 `--label us --profile us_stock --data eodhd --asset stock,etf`）把一条条目变成最小合法的 `markets.<标签>` 块：数据与下单同一场所写 `venue`，否则写 `data` 与 `broker`；`profile` 与标签不同才写；空过滤不输出。块经与配置加载器相同的规则检查（已注册场所、K 线与交易能力、profile、type、过滤项），所以打印出来的块能直接加载；被拒绝的条目返回 `invalid_market` 并指明出错字段。结果字段见 [CLI JSON 契约](./cli_json.md#行情与参考数据读取)。

`bot tool suggest-values --sid N --market 标签 --json` 针对一个已存品种和该市场的规则 profile，给出一手的名义金额（手量 × 合约乘数 × 最新已存收盘价；反向合约为面值 / 价）、最小下单金额、下单金额建议、一手的初始保证金（规则集自己的保证金模型）以及 `--lots` 手的钱包。每个数都带公式与币种；输出列出输入（已存乘数、手量、最小量、保证金率、定价所用价格及其 bar 的结束时间 `as_of_ms`）。它们是建议值，不是场所限制，也不是投资建议。输入缺失时 `value` 为 `null` 并给类型化原因（`no_price`、`missing_multiplier`、`missing_lot`、`missing_margin`、`missing_input`），不会猜数。金额以计价币计，不折算为 `base_currency`，折算用 `tool fx-rates --engine`。

## 基准货币、汇率与钱包

- `base_currency` 是基准货币：`stake_amount`、`strat.Notional` 等单笔金额、钱包与账户权益都以它表示，不论品种用什么货币计价。框架按汇率、合约乘数、保证金和手数把金额换算成下单数量。
- 省略 `base_currency` 时，只有每个声明了 `quote` 的市场都只写一个 `quote`、且是同一种货币、且没有 `type: inverse` 的市场才能自动推导；否则报 `base_currency_required`（无法推导，如多个市场计价币不同）或 `base_currency_ambiguous`（某个市场写了多个 `quote`，或有币本位市场）。`quote` 同时是品种过滤和简写名的优先顺序，引擎不会因此静默取第一个。
- 币本位市场（`type: inverse`）：持仓用结算币（如 `BTC`）保证金和结算，账本按结算币记账（`wallet_amounts` 的键写 `BTC`），而 `quote`（如 `USD`）只是报价币，说不出权益用哪种货币表示，所以必须显式写 `base_currency`。写结算币（`BTC`）时单笔金额、钱包与权益以币计，写 `USD`/`USDT` 时按币对价格折算：币对价格来自报价该币对的品种（合约自身的 `BTC/USD` 价格）或 `fx_rates`，缺失时按 `fx_unavailable` 处理（见汇率口径）。
  时序策略的 `dry_run`/实盘里，`base_currency` 必须写结算币（如 `BTC`），`stake_amount`、`wallet_amounts` 都按币计；由于 `base_currency` 整个配置只有一个值，一份时序 `dry_run`/实盘配置只能交易一种结算币的币本位合约（BTC 本位与 ETH 本位分开两份配置、分别启动）。回测可以写 `USD`/`USDT` 并同时跑多种结算币；此时初始资金只有币时，报告的总投入与收益率按启动时未知汇率记 0，收益率不可用，要看收益率请用结算币作 `base_currency`。
- `fx_rates` 是固定汇率，写法 `"FROM/TO": 汇率`，表示 1 FROM 折合多少 TO，反方向自动取倒数。它只用于没有行情可换算的货币对（如把 `USDT` 视作 1 `USD`）；其余货币对取报价该货币对的品种的最新价格。
- 查不到汇率时不会按 0 计：相关订单被拒（`EvtOrderRejected`，原因 `fx_unavailable`；账户无法估值时为 `value_unavailable`），账户估值报告为不可用。
- `wallet_amounts` 是回测与 `dry_run` 的初始资金，键是货币代码，值是该货币的初始余额。

```yaml
base_currency: USD
fx_rates: {USD/CNY: 7.2, USDT/USD: 1}  # 1 USD = 7.2 CNY；USDT 视作 1 USD
wallet_amounts: {USD: 100000}
stake_amount: 2000  # 单笔本金，USD 金额
```

### 汇率口径

存储的汇率是普通序列 `fx_rate`（周期 `1d`，字段 `rate`），自定义品种 `BASE/QUOTE`（`scope=custom`），`rate` 表示 1 单位 BASE 值多少 QUOTE。引擎各处折算共用同一个查询（`refdata.FXRates`），规则如下：

- **用哪个收盘**：一天的收盘价从该日结束时（`end_ms`，即次日 00:00 UTC）起才可用，当天内不可见，避免用到未来；查询时刻 T 取“可用时间不晚于 T”的最新一条。
- **周末与节假日**：没有行时不填 0 也不插值，沿用最近一条已知值，没有过期上限；第一条之前的时刻没有汇率。同一时刻有多条时取最后写入的一条，不大于 0 或非有限的值被丢弃。
- **换算路径**：同币种为 1；先找 `FROM/TO` 的存储序列，再找 `TO/FROM`（取倒数）；都没有时经基准货币 `base_currency`：`FROM → base → TO`，每条腿同样先正向后反向、同一时刻。引擎不配置其他中转货币，也不把稳定币视同锚定币：存储汇率的换算里 `USDT` 与 `USD` 是两个币种，要么写进 `fx_rates`，要么把与 `base_currency` 1:1 的币种列入 `pegged_currencies`（账户估值按 1 计，其余币种没有价格假设）。
- **优先级**：账本估值先看配置 `fx_rates`（正向或反向，只回答它自己的币对，不参与三角换算），再看市场里报价该货币对的品种的最新价格，最后才是存储的汇率（取运行时钟，回测为当前 K 线时刻）。报表折算（实盘统计与回测报告）先看 `fx_rates`，再看存储汇率，最后是账户钱包当前使用的汇率，取订单的平仓时刻（未平仓取开仓时刻）；每个订单用一个汇率折算，不逐日重估。
- **缺失**：没有汇率就是“不可用”，绝不按 1 或 0 代替。开仓定量与准入返回 `fx_unavailable`（计入 `rejectCounts`，发 `EvtOrderRejected`）；账户估值缺汇率时 `Available=false` 并列出缺失币种；报表中对应订单被排除并把币种列入 `fxUnavailable`；选股的换手折算在严格模式下报 `fx_unavailable` 错误，非严格模式带警告保持原币种。

只读读取与引擎一致：`bot tool fx-rates --base USD --quote CNY --start-ms … --end-ms … --json` 按币对和日期区间分页返回存储行（`time_ms` 为该日起点，`known_ms` 为可用起点，`rate`，`usable`）；加 `--engine` 则按上述规则返回引擎在给定时刻（`--at-ms`，或 `--start-ms/--end-ms/--step-ms` 网格，默认一天）使用的汇率，含 `source`（`stored`、`fixed`、`identity`、`unavailable`）与所读存储行（`legs[]`）。`--engine` 使用配置里的 `fx_rates` 与 `base_currency`（可用 `--via` 覆盖中转币）。引擎运行时才有的“品种最新价”一层不在读取范围内。两个后端（TimescaleDB、QuestDB）返回相同结果，读取不写库。

## 让策略运行在指定市场

`run_policy[].markets` 写该策略运行的市场标签，可写单个值或列表；省略表示全部市场。引用未配置的标签报 `run_policy[0].markets: unknown market "x", configured markets: ...`。

品种按（策略，市场）逐个决定，优先级从高到低：

1. 策略自己的 `pairs`；
2. 策略自己的 `universe`；
3. 根 `pairs` 中归属该市场的部分；
4. 市场的 `universe`；
5. `pairlists`。

都没有时报 `market <标签> has no pairs or universe: ...`。一个市场用 `pairs` 不影响其他市场。品种池的写法见[品种池](./universe.md)，期货主力与连续合约见[连续合约](./continuous_futures.md)。

### 品种名与 `label@symbol`

`pairs`、`run_policy[].pairs` 与 `pair_params` 的键可以写三种形式：

| 写法 | 示例 | 解析方式 |
| --- | --- | --- |
| 场所的完整品种代码 | `BTC/USDT`、`BTC/USDT:USDT`、`600519.SH`、`AAPL.US` | 直接查找 |
| 简写（基础币或代码） | `BTC`、`AAPL` | 按市场 `quote`、再按 `base_currency` 的优先顺序展开为唯一品种 |
| `市场标签@名称` | `us_stock@AAPL`、`crypto@BTC/USDT` | 只在该市场内解析 |

根 `pairs` 在全部市场中按标签顺序查找，策略的 `pairs` 只在该策略的市场中查找。同一个代码可以同时属于两个市场，它们是两个独立的品种（两个 sid、两个任务）：不带标签的名字在每个所属市场各取一个，带标签则只取该市场的。裸 `BTC/USDT` 是现货全名，不会展开为永续；永续写 `BTC/USDT:USDT` 或简写 `BTC`。

可能的解析错误：

- `<名称> is not an instrument of markets <标签列表>`：品种不属于所列市场。
- ``symbol <名称> is ambiguous: markets a, b; pass the market label (`label@<名称>` in configuration)``：需要单个品种的地方遇到跨市场同名而未写标签。
- `unknown market "x", markets are ...`：`label@` 指定的市场不存在。

## 账户与下单场所

一个账户只驱动一个**场所会话**（下单场所 + 市场类型）：一个账本、一份现金、一条订单流、一把发送者租约。账户交易哪个会话由 `venue` 与 `market_type` 决定，规则是同一份函数（`config.Config.BindAccount`），`bot trade` 启动和 `bot tool validate-config --for live` 用的就是它，所以静态检查与启动结果一致：

- `accounts.<账户名>.venue` 是该账户下单的场所，须是某个市场的下单场所，否则报 `accounts.<名>.venue: "x" is not the broker of any market`。
- `accounts.<账户名>.market_type`（`spot`、`margin`、`linear`、`inverse`、`option`，即 `markets.<标签>.type`）是账户交易的市场类型。同一场所有多个市场类型时必须写；只有一个类型时可省略。写了但没有任何该场所的市场是这个类型，加载时报 `account_market_type_invalid`（没写 `type` 的市场用场所默认类型，不匹配任何 `market_type`，请给市场写明 `type`）。
- 全部市场只有一个下单场所时 `venue` 可省略，账户自动绑定到它；有多个场所时，只写 `market_type` 且只有一个场所有该类型的市场，也能确定场所。
- 其余情况都需要写明：多个下单场所时账户须写 `venue`（`account_venue_invalid`，字段 `accounts.<名>.venue`，带凭据的账户加载时就报，没有凭据的模拟账户在 `trade` 与 `validate-config --for live` 时报）；同一场所多个市场类型时须写 `market_type`（`account_market_type_invalid`）；同一场所与类型的市场因 `options` 或 `kind: perp/future` 不同而成为多个会话时报 `account_session_ambiguous`，让它们的 `options` 一致或拆开账户。
- 运行里没有账户交易的下单市场：有策略（`run_policy`）运行在它上面时，该策略永远下不了单，`validate-config --for live` 报错 `market_without_account`（字段 `markets.<标签>`）；没有策略用它（策略的 `markets` 不含它）时只是只读数据，给出同一代码的警告。
- 凭据写在与 `venue` 并列的 `prod`（`env: prod`）和 `test`（`env: test`）下，字段为 `api_key`、`api_secret`、`password`、`uid`、`token`、`extra`。哪些必填由场所声明，非空的凭据块在加载配置时校验，例如 `accounts.main.prod: venue longbridge requires credential token`。

**一个账户不跨会话**，所以：多场所要每个场所一个账户；同一场所的现货和合约要每个市场类型一个账户，账户各有账本、资本与发送者租约。统一账户的场所（现货与合约共用一份交易所钱包）没有被 banbot 拆分：两个账户读到的是同一份交易所余额，请用各账户的 `execution` 资本与风险上限（见[共享账户与 Hub](./execution.md)）自行划分额度。`prod` 与 `test` 里没有 `account` 的策略会在所有可交易账户上运行；`dry_run` 同样：没有 `account` 的策略在所有可交易账户上运行（每个场所一个纸面账户，各自一份账本），所以多场所纸面盘只需每个场所一个账户，不必按账户各写一份 `run_policy`；只想让策略跑在某些账户上时才写 `account`（需显式 `engine: time_series`）。

最小写法（`bot tool validate-config --for live` 通过；账户下的 `execution` 声明见[共享账户与 Hub](./execution.md)）。单一场所，一个纸面账户：

```yaml
# bind-example: single-venue
base_currency: USDT
env: dry_run
markets:
  crypto: {venue: binance, type: linear}
accounts:
  default: {}
run_policy:
  - {name: MyStrategy, run_timeframes: [1h]}
```

多个场所的 `dry_run`，每个场所一个无凭据的纸面账户（只写 `accounts.default: {}` 会被 `account_venue_invalid` 拒绝）：

```yaml
# bind-example: multi-venue-dry-run
base_currency: USDT
env: dry_run
markets:
  bn: {venue: binance, type: linear, profile: crypto}
  by: {venue: bybit, type: linear, profile: crypto}
accounts:
  bn: {venue: binance}
  by: {venue: bybit}
run_policy:
  - {name: MyStrategy, run_timeframes: [1h]}
```

多个场所的 `prod`，每个场所一个带凭据的账户（`env: test` 同理，凭据写在 `test` 下）。结算币种相同的账户各写自己的 `wallet_amounts`（根级金额不会在账户间拆分，否则报 `execution_capital_shared`）：

```yaml
# bind-example: multi-venue-prod
base_currency: USDT
env: prod
markets:
  bn: {venue: binance, type: linear, profile: crypto}
  by: {venue: bybit, type: linear, profile: crypto}
accounts:
  bn: {venue: binance, wallet_amounts: {USDT: 3000}, prod: {api_key: "${BINANCE_KEY}", api_secret: "${BINANCE_SECRET}"}}
  by: {venue: bybit, wallet_amounts: {USDT: 3000}, prod: {api_key: "${BYBIT_KEY}", api_secret: "${BYBIT_SECRET}"}}
run_policy:
  - {name: MyStrategy, run_timeframes: [1h]}
```

同一场所的现货加合约，每个市场类型一个账户（两个账户可以用同一组 API 凭据；`dry_run` 同样每个类型一个账户，去掉凭据即可）：

```yaml
# bind-example: same-venue-spot-futures
base_currency: USDT
env: prod
markets:
  spot: {venue: binance, type: spot, profile: crypto}
  perp: {venue: binance, type: linear, profile: crypto}
accounts:
  spot: {market_type: spot, wallet_amounts: {USDT: 3000}, prod: {api_key: "${BINANCE_KEY}", api_secret: "${BINANCE_SECRET}"}}
  perp: {market_type: linear, wallet_amounts: {USDT: 3000}, prod: {api_key: "${BINANCE_KEY}", api_secret: "${BINANCE_SECRET}"}}
run_policy:
  - {name: MyStrategy, run_timeframes: [1h]}
```

多个下单场所、每个场所一个账户：

```yaml
name: mixed
env: dry_run
markets:
  crypto: {venue: binance, type: linear, kind: perp, quote: USDT}
  cn_stock: {data: tushare, asset: stock}  # 无 broker：仅研究/回测
  us_stock: {data: eodhd, broker: longbridge, asset: [stock, etf]}
venues:
  tushare: {api_key: your-tushare-token}
  eodhd: {api_key: your-eodhd-token}
base_currency: USD
stake_amount: 1000
wallet_amounts: {USD: 100000}
time_start: "20240101"
time_end: "20250101"
run_policy:
  - name: Demo
    markets: [crypto]  # 只在 crypto 市场运行
    run_timeframes: [1h]
  - name: Demo
    markets: [cn_stock, us_stock]
    run_timeframes: [1d]
pairs: [BTC, 600519.SH, AAPL.US]  # 根 pairs 在全部市场中解析，各策略只取自己市场内的品种
accounts:
  crypto_acc:
    venue: binance
    prod: {api_key: vvv, api_secret: vvv}
  stock_acc:
    venue: longbridge
    prod: {api_key: vvv, api_secret: vvv, token: vvv}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

### 纸面账户

既没有凭据也没有 `venue` 的账户是纸面账户：回测里这一个账户交易所有市场（回测不开场所会话）；`dry_run` 与实盘一样一个账户只对应一个场所会话，只有一个会话时整块留空即可，多个会话时按上面的规则写 `venue`/`market_type`：

```yaml
accounts:
  paper: {}
```

`prod`/`test` 整块留空或省略始终合法，所以回测与 `dry_run` 不需要任何凭据。

## 只改配置切换市场

策略只使用通用 API（基准货币金额、`s.Facts().Rules()`、`s.Facts().Cal()`、`OnEvent`）时，同一份代码可以原样运行在任何市场，市场差异由规则与日历承担。写法约定见[跨市场通用策略](./strat_custom.md#multi_market)。

下面的配置让内置示例 `examples:ma_cross` 同时运行在加密货币、美股和 A 股三个市场，`examples:quality_stock` 只运行在两个股票市场：

```yaml
name: three_markets
env: dry_run
markets:
  crypto:
    venue: binance
    type: spot
    quote: USDT
    universe: {symbols: [BTC/USDT, ETH/USDT]}
  us_stock:
    data: eodhd
    asset: [stock, etf]
    universe: {symbols: [AAPL, MSFT]}
  cn_stock:
    data: tushare
    asset: stock
    universe: {index: 000300.SH, top_by: amount, max: 20, min_value: 50000000, back_period: 20d}
venues:
  eodhd: {api_key: your-eodhd-token}
  tushare: {api_key: your-tushare-token}
base_currency: USD
fx_rates: {USD/CNY: 7.2, USDT/USD: 1}  # 1 USD = 7.2 CNY；USDT 视作 1 USD
wallet_amounts: {USD: 100000}
stake_amount: 2000  # 单笔本金，base_currency（USD）金额；A 股单价过高时不足一手会被拒（below_lot）
time_start: "20240101"
time_end: "20250101"
run_timeframes: [1h]
run_policy:
  - name: examples:ma_cross
    markets: [crypto, us_stock, cn_stock]
    params: {fast: 5, slow: 20}
  - name: examples:quality_stock
    markets: [us_stock, cn_stock]
    pairs: [us_stock@AAPL, 600519.SH]  # 策略自己的品种（label@symbol 指定市场），覆盖这两个市场的 universe
    params: {min_roe: 0.12, max_pe: 30, skip_open: 30, exit_before_close: 10}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

同一个策略在三个市场的表现差异完全来自规则与日历：

| 行为 | crypto（现货） | us_stock | cn_stock |
| --- | --- | --- | --- |
| 做空 | 不允许（`no_short`） | 现金账户不允许 | 不允许 |
| 当日买入当日卖出 | 可以 | 可以 | T+1，当日买入部分不可卖（`not_sellable`） |
| 最小买入 | 场所的步长与最小名义金额 | 1 股 | 100 股的整数倍（不足报 `below_lot`） |
| 交易时间 | 全天候 | 交易所时段 | 交易所时段，含午休 |
| 计价币 | USDT，按 `fx_rates` 折 USD | USD | CNY，按 `fx_rates` 折 USD |

要把策略从一个市场换到另一个市场，只需改 `markets`、`run_policy[].markets`、品种（`pairs` 或 `universe`）以及 `base_currency`/`fx_rates`。

## 市场能力声明

每个内置规则 profile 在 `market/rule/profile/profiles/*.yml` 的 `capabilities` 块里声明该市场的能力与验证证据，新增 profile 必须声明（测试 `TestEveryProfileDeclaresCapabilities`），本表由测试 `TestDocsCapabilityTableMatchesDeclarations` 与声明逐行比对。`bot tool capabilities --json` 以机器可读形式给出同一份声明和库内实际存储的覆盖。

| profile | 时区 | 验证状态 | 复权因子 | 连续合约 | 期权链 | 基本面 |
| --- | --- | --- | --- | --- | --- | --- |
| `bond` | America/New_York | `verified` | 否 | 否 | 否 | 否 |
| `cn_future` | Asia/Shanghai | `verified` | 否 | 是 | 否 | 否 |
| `cn_stock` | Asia/Shanghai | `verified` | 是 | 否 | 否 | 是 |
| `crypto` | UTC | `verified` | 否 | 否 | 是 | 否 |
| `forex` | America/New_York | `rules_verified` | 否 | 否 | 否 | 否 |
| `hk_stock` | Asia/Hong_Kong | `rules_verified` | 是 | 否 | 否 | 是 |
| `us_future` | America/Chicago | `rules_verified` | 否 | 是 | 否 | 否 |
| `us_stock` | America/New_York | `verified` | 是 | 否 | 是 | 是 |

声明表示引擎有对应路径，不表示某个数据库里一定有数据：实际存储的基本面、指数成分和汇率见 `tool capabilities --coverage`。验证状态由证据推出：`verified` 表示有在真实数据库上跑该市场的端到端或等价测试，`rules_verified` 表示只有规则取值被测试对照来源固定，`declared` 表示只有声明、没有测试。

## 场所目录

`bot tool venues --json` 列出 banexg 注册表里的全部场所，事实都来自 banexg 的描述（能力接口、凭据字段、测试环境构造、验证记录），本表由测试 `TestDocsVenueTableMatchesRegistry` 与注册表逐行比对。`角色`：`tradable` 能下单（有 `OrderTrader` 能力），`data_only` 只提供数据。`dry_run`：场所能提供 K 线，可作为模拟盘的数据来源；`testnet`：能交易且构造器接受 `env: test`；`prod`：能在真实场所交易。验证状态：`testnet_verified` 在场所测试环境下过单（范围见各场所说明）、`partly_verified` 只跑过部分鉴权调用、`not_verified` 只有离线测试、`not_applicable` 数据源或本地规则。能力不等于已在真实场所验证，先用测试环境和小额验证。

| 场所 | 资产类别 | 角色 | dry_run | testnet | prod | 验证状态 |
| --- | --- | --- | --- | --- | --- | --- |
| `alpaca` | stock, etf | `tradable` | 是 | 是 | 是 | `testnet_verified` |
| `aster` | crypto | `tradable` | 是 | 是 | 是 | `not_verified` |
| `backpack` | crypto | `tradable` | 是 | 否 | 是 | `not_verified` |
| `binance` | crypto | `tradable` | 是 | 是 | 是 | `testnet_verified` |
| `bingx` | crypto | `tradable` | 是 | 是 | 是 | `not_verified` |
| `bitget` | crypto | `tradable` | 是 | 是 | 是 | `not_verified` |
| `bybit` | crypto | `tradable` | 是 | 是 | 是 | `not_verified` |
| `china` | future | `data_only` | 否 | 否 | 否 | `not_applicable` |
| `coinbase` | crypto | `tradable` | 是 | 是 | 是 | `not_verified` |
| `cryptocom` | crypto | `tradable` | 是 | 是 | 是 | `not_verified` |
| `ctrader` | forex, cfd | `tradable` | 是 | 是 | 是 | `not_verified` |
| `databento` | future | `data_only` | 是 | 否 | 否 | `not_applicable` |
| `deribit` | crypto | `tradable` | 是 | 是 | 是 | `testnet_verified` |
| `dydx` | crypto | `tradable` | 是 | 是 | 是 | `partly_verified` |
| `edgex` | crypto | `tradable` | 是 | 否 | 是 | `not_verified` |
| `eodhd` | stock, etf, index | `data_only` | 是 | 否 | 否 | `not_applicable` |
| `extended` | crypto | `tradable` | 是 | 是 | 是 | `not_verified` |
| `gate` | crypto | `tradable` | 是 | 是 | 是 | `testnet_verified` |
| `grvt` | crypto | `tradable` | 是 | 是 | 是 | `not_verified` |
| `htx` | crypto | `tradable` | 是 | 否 | 是 | `not_verified` |
| `hyperliquid` | crypto | `tradable` | 是 | 是 | 是 | `not_verified` |
| `ig` | forex, cfd | `tradable` | 是 | 是 | 是 | `not_verified` |
| `kis` | stock, etf | `tradable` | 是 | 是 | 是 | `not_verified` |
| `kraken` | crypto | `tradable` | 是 | 是 | 是 | `not_verified` |
| `kucoin` | crypto | `tradable` | 是 | 否 | 是 | `not_verified` |
| `lighter` | crypto | `tradable` | 是 | 是 | 是 | `not_verified` |
| `longbridge` | stock, etf | `tradable` | 是 | 否 | 是 | `not_verified` |
| `massive` | stock, etf | `data_only` | 是 | 否 | 否 | `not_applicable` |
| `mexc` | crypto | `tradable` | 是 | 否 | 是 | `not_verified` |
| `oanda` | forex, cfd | `tradable` | 是 | 是 | 是 | `not_verified` |
| `okx` | crypto | `tradable` | 是 | 是 | 是 | `testnet_verified` |
| `pacifica` | crypto | `tradable` | 是 | 是 | 是 | `not_verified` |
| `paradex` | crypto | `tradable` | 是 | 是 | 是 | `partly_verified` |
| `saxo` | stock, etf, forex | `tradable` | 是 | 是 | 是 | `testnet_verified` |
| `tiger` | stock, etf | `tradable` | 是 | 否 | 是 | `not_verified` |
| `tqsdk` | future | `tradable` | 是 | 是 | 是 | `not_verified` |
| `tradovate` | future | `tradable` | 是 | 是 | 是 | `not_verified` |
| `tushare` | stock, etf, index | `data_only` | 是 | 否 | 否 | `not_applicable` |
| `ustreasury` | bond | `data_only` | 是 | 否 | 否 | `not_applicable` |
| `webull` | stock, etf | `tradable` | 是 | 是 | 是 | `not_verified` |
| `zerodha` | stock, etf, future | `tradable` | 是 | 否 | 是 | `not_verified` |

`pacifica`、`extended` 的 K 线成交量：旧版本下载的数值是实际值的两倍，需删除这些品种的已存 K 线后重新下载。

凭据字段、默认市场类型、主机变体、能力接口列表与验证范围说明见 `tool venues --json`，不在此表中。

## 会话市场的 bar 时间戳

有会话日历的市场（A 股、美股、期货）这样标注 K 线：日线及更长周期 bar 的时间戳是其首个交易日在日历时区的当地零点（上海的日线为前一日 16:00 UTC），真实收盘是最后一个交易时段的结束（15:00/16:00 当地）；日内 bar 从首个出 bar 时段的开盘起算，按日截断（A 股 1h：09:30、10:30、13:00、14:00）。导入器、存储、时序引擎和因子引擎共用这一套。因子引擎在 bar 的收盘时刻决策：日线在收盘时可见，而不是在时间戳时刻；一个因子策略的决策网格跟随多数品种的日历，其他日历的品种用 `asof` 取最新已收盘 bar。品种的 `calendar_id` 为空或日历未装载时按 24x7 的 UTC 日处理，此时当地零点的日线与决策网格错位，运行以 `factor_grid_misaligned` 错误结束（`events.jsonl` 的 `run-completed` 行、`tool factor-analysis --json` 的 `issues` 中可见），请先修正 `calendar_id`，不要把数据平移到 UTC 零点。

## 相关的每市场设置

- `markets.<标签>.rules`：该市场的规则补丁（`class` 与按品种的 `symbols`），见[交易规则](./trading_rules.md)“在配置中覆盖规则”。
- `markets.<标签>.adjust`：K 线读取时的复权方式，见[复权](./adjustment.md)与[公司行为](./corp_actions.md)。
- `markets.<标签>.universe`：市场品种池，见[品种池](./universe.md)。
- `markets.<标签>.roll` 与 `run_policy[].roll`：连续合约换月，见[连续合约](./continuous_futures.md)。
- 期权与债券的规则和限制见[期权与债券](./options_bonds.md)。
- 多市场组合的报表货币与年化口径见[报表](./reports.md)。

## 常见校验错误

以下错误在加载配置时给出，不访问网络。完整列表见[配置：常见校验错误](./configuration.md#常见校验错误)。

| 情况 | 报错 |
| --- | --- |
| 没有 `markets` | `` `markets` is required: declare at least one market, e.g. `markets: {crypto: {venue: binance, type: linear}}` `` |
| 仍写 `exchange`、`market_type`、`contract_type`、`extra_markets`、`stake_currency` | `` `exchange` is no longer a configuration key: ... ``，并给出替代写法 |
| 标签不合法 | `markets.<标签>: a market label must match ^[a-z][a-z0-9_]*$` |
| 键拼错（如 `brokr`） | `markets.<标签>.brokr is not a configuration key (did you mean "broker"?)` |
| `venue` 与 `data`/`broker` 同时写 | ``markets.<标签>: use either `venue` (data and broker are the same) or `data` with an optional `broker`, not both`` |
| 没有行情场所 | ``markets.<标签>: a data venue is required (`venue` or `data`)`` |
| 场所 id 未注册 | `markets.<标签>.data: unknown venue "x", registered venues: ...` |
| 行情场所不能提供 K 线 | `venue "x" cannot serve klines (it lacks the OHLCVFetcher capability), pick a data venue` |
| `venue` 写了只读数据源 | ``venue "x" cannot trade (it lacks the OrderTrader capability); write `data: x` to research and backtest this market, and add a `broker` to trade it`` |
| 标签不是内置 profile 且未写 `profile` | `markets.<标签>.profile is required: "<标签>" is not an embedded rule profile (...)` |
| `profile` 不存在 | `markets.<标签>.profile: unknown rule profile "x", embedded profiles: ...` |
| `type` 取值错误 | `markets.<标签>.type: unknown market type "x", expected one of: spot, margin, linear, inverse, option` |
| `asset`/`kind` 取值错误 | `markets.<标签>.asset: unknown value "x", expected one of: ...` |
| 凭据仍嵌套在场所名下 | ``accounts.<名>.<场所>: credentials are no longer nested under the venue name; write `venue: <场所>` with `prod`/`test` beside it`` |
| 凭据键拼错（如 `api_keyy`） | `accounts.<名>.prod.api_keyy is not a credential key (known: api_key, api_secret, password, uid, token, extra)` |
| `extra` 里写了凭据字段 | `accounts.<名>.prod.extra.<键>: this is a credential field of the block, not an extra` |
| 没有任何市场有 broker 却给账户写了 `venue` | `accounts.<名>.venue: "x" is not the broker of any market (no market has a broker)` |
