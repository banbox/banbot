---
title: "Dashboard 与统计 API 载荷"
---

实盘 Dashboard（`api_server`）的账户与统计接口是带版本的契约：站点（bansite）和其他外部程序据此读取登录令牌、余额、持仓与当日/历史统计。本页逐接口列出路径、字段和版本；字段由 Go 结构体生成，并由 golden 测试固定。命令行输出的契约见 [CLI JSON 契约](./cli_json.md)。

## 版本规则

- 每个载荷是一个 JSON 对象，顶层带整数 `schema_version`，不再套信封（与回测 `detail.json` 的 `schema_version` 同一风格）。
- 同一版本内只增补字段，已有字段的名字、类型和含义不变；重命名、删除或改义才提高整数版本。读取方应忽略未知字段。
- 字段名沿用既有写法（大多为 camelCase，余额与账户快照为 snake_case），不为统一风格改名。
- 数值金额均为 `float64`；不可得的数值在 JSON 中是 `null`（账户快照）或省略（余额的 `rate`），不用 0 代替。
- 错误不带 `schema_version`：HTTP 状态码加 `{"code":"…","message":"…"}`（可带 `field`、`details`）。
- 这些接口同时是 MCP 工具（`get_balance`、`get_account_snapshot`、`get_today_stats`、`get_statistics` 等），返回同一载荷。

| 接口 | 方法与路径 | 当前版本 |
| --- | --- | --- |
| [登录](#登录) | `POST /api/login` | 1 |
| [机器人状态](#机器人状态) | `GET /api/bot/bot_info` | 1 |
| [余额](#余额) | `GET /api/bot/balance`、`POST /api/bot/refresh_wallet` | 1 |
| [账户快照](#账户快照) | `GET /api/bot/account_snapshot` | 1 |
| [策略任务](#策略任务) | `GET /api/bot/stg_jobs` | 1 |
| [当日统计](#当日统计) | `GET /api/bot/today_num` | 1 |
| [历史统计](#历史统计) | `GET /api/bot/statistics` | 1 |
| [交易品种](#交易品种) | `GET /api/bot/task_pairs` | 1 |
| [分组统计](#分组统计) | `GET /api/bot/group_sta` | 1 |
| [绩效分组](#绩效分组) | `GET /api/bot/performance` | 1 |
| [分策略/分市场日净值](#分策略分市场日净值) | `GET /api/bot/strategy_equity` | 1 |

站点实际使用的是 `POST /api/login`（取 `token`）和 `GET /api/bot/today_num`（每 10 分钟更新机器人的当日成交/持仓盈亏）；其余接口供 Dashboard 前端与 AI 工具读取。`/api/bot/*` 请求需带 `X-Authorization: Bearer <token>` 和 `X-Account: <账户名>`。控制类接口（`/api/bot/open_gate`、`/api/bot/order_halt`、`/api/bot/exec_status`）不带 `schema_version`，见[实盘交易](./live_trading.md#开仓闸门-只平不开)与[共享账户与 Hub](./execution.md#运行与排障)。开发端 Web（`web/dev`）的接口属于研究端 UI，不在本页的契约内。

## 多账户

一个机器人运行多个账户（实盘；模拟盘需策略写明 `run_policy[].account`，见[配置](./configuration.md#多账户配置)）时，所有账户共用一个 `api_server` 端口、一套登录、WebSocket 与网关链路。账户相关接口按 `X-Account` 请求头分发到该账户自己的运行时（`/api/inspect_result` 取查询参数 `account`），所以 `/api/bot/*` 在每个账户上的路径、参数与载荷都相同：

- 登录返回的 `accounts` 是该用户在 `api_server.users[].acc_roles` 里被授予且已配置的账户；切换账户只需换 `X-Account`，无需重新登录。
- `X-Account` 缺失为 400；用户无该账户授权或账户不存在均为 403（不泄露账户是否存在）；账户的运行时尚未启动时同为 403，稍后重试。
- `/api/bot/ws` 的账户由 WebSocket 子协议 `account.<base64url 账户名>` 指定；`/api/ws/ohlcv` 与 `/api/kline/*` 是全进程共用的行情接口，品种在各账户的运行时间依次解析。
- 审批日志在多个可交易账户时按账户分目录（`<数据目录>/approvals/<账户>`）；每个账户各有审批服务，规则按 `rules[].account` 加载，批准一个账户的申请不会放行另一个账户的；真实账户的 MCP 审批对每个账户各自要求 `allow_real_account` 与硬限额规则。
- 反向注册节点（`gateway_link`）一次连接上报全部账户，节点令牌与 `grants` 须覆盖这些账户；`gateway_read` 按 `X-Account` 选择账户的读取器。

每个账户有自己的订单历史、统计和权益曲线，`dry_run` 与 `prod`、`test` 一样。从“各账户共用一份历史”的版本升级的 `dry_run` 机器人，旧历史留给其中一个账户：按名称排序、在其中有订单的第一个账户。记录不删除、不移动，其他账户从空历史开始，日志会写明两者。保留旧历史的账户读取时只返回 `archive_key` 指向它的已平仓订单；无法归属的部分带 `history_shared_across_accounts: true`（键里没有账户的记录，以及升级前的权益曲线和分策略权益），DashBoard 在这些位置提示“历史共用”。改名后的 `dry_run` 账户视为新账户，历史从空开始。

## 登录

`POST /api/login`，请求体 `{"username","password"}`（按配置还可带 `turnstile_token` 或 `pow_token`）。

| 字段 | 含义 |
| --- | --- |
| `schema_version` | 1 |
| `name` | 机器人名称（配置 `name`） |
| `token` | JWT，之后放入 `X-Authorization: Bearer …` |
| `env` | 运行环境：`prod` 或 `dry_run` |
| `markets` | 运行的市场列表，元素 `{label, profile, data_venue, trade_venue?, type?}` |
| `accounts` | 账户名到角色的映射 |

## 机器人状态

| 字段 | 含义 |
| --- | --- |
| `schema_version` | 1 |
| `cpuPct`、`ramPct` | 机器 CPU 与内存占用百分比（采样约 1 秒） |
| `lastProcess` | 最近一次处理行情的时间戳（毫秒）；尚未收到任何行情时为 0 |
| `env` | 运行环境 |
| `allowTradeAt` | 账户暂停开仓至该毫秒时间戳，0 为未暂停 |

`GET /api/bot/exec_status` 还返回 `feed`，即该账户行情数据的新鲜度，用于识别“接口正常但数据源已停滞”的机器人：`now_ms`、`start_ms`、`heartbeat_ms` / `heartbeat_age_ms`（最近一次收数），以及（在任务交易的品种中、按自身最细周期计）落后交易日历最多的品种的 `pair`、`last_bar_ms` / `last_bar_age_ms`、`expected_bar_ms`（日历预计的下一根开盘，休市时在未来）和 `min_timeframe_ms`（该品种最细周期；尚无 K 线时为任务最小周期）。未知项省略。当 `now_ms - expected_bar_ms`（尚无 K 线时为 `now_ms - start_ms`）超过 `min_timeframe_ms` 的 3 倍时，DashBoard 提示行情可能停滞。

## 余额

`GET /api/bot/balance` 与 `POST /api/bot/refresh_wallet`（先向交易所刷新再返回）同一载荷。

| 字段 | 含义 |
| --- | --- |
| `schema_version` | 1 |
| `total` | 账户总额（基准货币） |
| `items[].symbol` | 币种 |
| `items[].total` | 总额（含未实现盈亏 `upol`） |
| `items[].upol` | 未实现盈亏 |
| `items[].free` | 可用 |
| `items[].used` | 占用（冻结、保证金） |
| `items[].total_fiat` | 折合基准货币；没有汇率时为 0 |
| `items[].frozen`、`unsettled`、`receivable`、`rate` | 仅账本账户（模拟账户、执行账户）有：冻结、未交收、应收和对基准货币的汇率；没有汇率时 `rate` 省略。真实账户的交易所余额只有上面六个字段 |

## 账户快照

来自账户账本的每币种现金与每品种持仓，字段在 `execution/ledger.AccountView` 之上平铺。

| 字段 | 含义 |
| --- | --- |
| `schema_version` | 1 |
| `account`、`source` | 账户名；账本来源：`ledger`（模拟账本）、`execution`（内嵌执行账户）、`hub`（Hub 快照）、`wallet`（真实账户的交易所余额） |
| `positions_available` | 来源是否含持仓（`wallet` 为 false） |
| `buckets_known` | 持仓的今仓/昨仓/可卖是否已知（Hub 快照为 false，三者为 0） |
| `base`、`equity` | 基准货币；账户权益（缺汇率或标记价时为 `null`，缺项列在 `missing_rates`、`missing_marks`） |
| `cash[]` | `currency`、`total`、`free`、`frozen`、`unsettled`、`receivable`、`margin`、`unrealized`、`rate`、`total_base`、`free_base`；带 `_base` 的与 `rate` 在没有汇率时为 `null` |
| `positions[]` | `instrument`、`symbol`、`currency`、`long`/`short`（`qty`、`sellable`、`today`、`yesterday`、`frozen`、`locked`、`cost`、`avg_price`）、`mark`、`value`、`value_base`、`unrealized`、`unrealized_base`、`buckets_assumed` |
| `instruments` | 持仓品种的目录事实，键为品种 id：`sid`、`symbol`、`scope`、`asset`、`kind`、`market`、`venue`、`combined`、`list_ms`、`delist_ms`、`agg_rules` |

## 策略任务

| 字段 | 含义 |
| --- | --- |
| `schema_version` | 1 |
| `jobs[]` | `pair`、`strategy`、`tf`、`price`（最新价）、`odNum`（未平订单数）、`lastBarMS` |
| `strats` | 策略名到已加载版本号的映射 |

## 当日统计

站点读取的接口。盈亏为基准货币；“当日”按品种自己的交易日而非 UTC 日。

| 字段 | 含义 |
| --- | --- |
| `schema_version` | 1 |
| `running` | 机器人有运行中的任务 |
| `dayDoneNum`、`dayDonePft` | 当日已平订单数与盈亏 |
| `dayOpenNum`、`dayOpenPft` | 当前未平订单数与浮动盈亏 |
| `fxUnavailable` | 缺汇率而未计入盈亏的币种；无则为 `[]` |

## 历史统计

| 字段 | 含义 |
| --- | --- |
| `schema_version` | 1 |
| `orderNum`、`doneOrderNum` | 全部订单（含持仓中）与已平订单数 |
| `doneProfitSum`、`doneProfitMean`、`doneProfitPctSum`、`doneProfitPctMean` | 已平订单的盈亏合计、均值，及占成本的百分比（合计按总成本，均值按单笔收益率，单位 %） |
| `allProfitSum`、`allProfitMean`、`allProfitPctSum`、`allProfitPctMean` | 同上，含持仓中订单 |
| `firstOdTs`、`lastOdTs` | 首/末笔订单入场时间（秒） |
| `avgDuration` | 平均持仓秒数 |
| `bestPair`、`bestProfitPct` | 收益率最高的已平订单的品种与收益率（小数，0.1 即 10%） |
| `winNum`、`lossNum`、`winRate`、`profitFactor` | 盈亏单数、胜率（0–1）、盈亏比（总盈利/总亏损；没有亏损时为 `null`） |
| `expectancy`、`expectancyRatio` | 按日盈亏计的期望与期望比 |
| `maxDrawdownPct`、`maxDrawdownVal` | 按日盈亏的最大回撤（%、金额） |
| `totalCost` | 全部订单入场成本合计 |
| `botStartMs`、`runTfs`、`markets`、`pairs` | 启动时间、运行周期、市场（同登录的 `markets`）与品种 |
| `fxUnavailable` | 同当日统计 |

## 交易品种

`GET /api/bot/task_pairs?start_ms=&end_ms=`：`{schema_version, pairs: [品种…]}`，时间范围内成交过的品种。

## 分组统计

`GET /api/bot/group_sta`：`{schema_version, items[], next_cursor?}`，列表不分页（`next_cursor` 恒省略）。`items[]` 为 `key`、`holdHours`、`totalCost`、`profitSum`、`profitPct`、`closeNum`、`winNum`、`winRate`（`winNum/closeNum`，0 到 1），另有 `nums`（订单序列抽样，至多 300）、`minTime`、`maxTime`。

## 绩效分组

`GET /api/bot/performance?group_by=symbol|month|week|day`：`{schema_version, items[], enters[], exits[], total, durations}`，三个数组的元素同上（无 `nums`、`minTime`、`maxTime`），`enters`/`exits` 按入场/出场标签分组。`total` 是请求范围内全部已平仓订单的合计（同样的字段，`key` 为空，没有订单时为零值），页面的合计与胜率都取自后端。`durations` 是 `{wins, draws, losses}`：请求范围内盈利、持平、亏损已平仓订单的平均持仓时间（秒），没有订单的一类为 0。没有运行任务时三个数组为空。

## 机器人订单

`GET /api/bot/orders`（`list_orders`）与 `GET /api/bot/order_detail`、Agent 订单读取返回的每个订单是一个持仓记录：`enter` 为入场腿，`exit` 为出场腿（有出场后才有）。除订单字段与 `curPrice` 外，引擎给出各腿的角色，站点不必再用入场关联推断平仓：

| 字段 | 含义 |
| --- | --- |
| `enter_intent` | 入场腿：`{is_exit:false, position_side}` |
| `exit_intent` | 出场腿（包括部分平仓拆出的腿），订单尚无出场腿时省略：`{is_exit:true, position_side}` |

`order_ref` 标识持仓本身，持仓中与平仓后保持一致。`id` 则不同：执行账户的未平仓订单使用账本派生的 ID，平仓后写入历史库的记录有自己的数据库 ID。没有账本批次的订单省略该字段。

`position_side` 为 `long` 或 `short`，即订单所属持仓的方向（对冲模式的交易所持仓方向；单向和现货为订单方向）。角色取自创建腿时写入的 `enter` 标记，旧订单同样适用，无需迁移。

## 平仓预览

`GET /api/bot/close_preview?source=bot&order_id=<ID|all>`（或 `source=position`）返回 `items[]`：`symbol`、`side`、`quantity`、`notional`、`pnl`，以及它们的单位：`currency`（`notional` 与 `pnl` 的币种：反向合约为结算币，否则为计价币）、`price_currency` 和 `quantity_unit`（基础币；按张或手计数时为 `contract`）。品种未知时省略单位字段。本接口不会平任何仓位。

## 被拒绝的开仓

`GET /api/bot/refused_entries` 回答“为什么没有交易”：按账户列出确定被拒绝、没有下单的策略开仓（结果未知的订单不列，重新开仓前请先核对持仓），新在前（`time_ms`、`pair`、`strategy`、`timeframe`、`side`、`tag`、`code`、简短说明 `detail`（不可信文本），AI 建议拒绝另带 `advice_record_id`）。过滤 `from_ms`、`to_ms`（不含）、`code`、`pair`、`strategy`；用 `cursor` 与 `limit` 分页（默认 50，最大 200）。记录只保存在内存中：`since_ms` 是开始记录的时间（机器人启动），每账户最多保留 `capacity`（500）条，`dropped` 是未能记录的条数，重启后清空。手动开仓不列入。订单页在机器人订单下方显示。

## 分策略分市场日净值

`GET /api/bot/strategy_equity?start_ms=&end_ms=`（MCP `get_strategy_equity`，`read` 级）把账户的净值曲线按策略与市场拆分。`start_ms`、`end_ms` 限定日期范围（毫秒，缺省不限，起点晚于终点为 400）。回测 `detail.json` 的 `strategyEquity` 是同一结构。Dashboard「绩效」页和回测报告「收益」页都据此画出各策略（或各市场）的累计贡献线，并单独画出账户净值变化与 `unattributed`；没有该字段的旧回测报告只显示一行说明。

| 字段 | 含义 |
| --- | --- |
| `schema_version` | 1 |
| `currency`、`initial` | 币种与曲线起点 |
| `dates` | 每个 UTC 日的结束时间（毫秒），最后一项是当前时刻；与回测的 `dailyEquity` 第一列同一网格 |
| `equity` | 各日账户净值（机器人曲线，同 `equity_curve?kind=bot`） |
| `strategies`、`markets` | `{series: {名称: [累计贡献…]}, unattributed: […]}`；订单无策略名或市场时归入名称 `unknown` |
| `sum_rule` | 恒等式说明 |

`series` 的值是累计贡献而非净值：策略（市场）在当日结束前已平订单的净盈亏（含手续费与资金费）加上当日仍持有订单的浮动盈亏。每一天、每个维度都满足 `equity[i] = initial + Σ series[*][i] + unattributed[i]`，当日仍持有订单的浮动盈亏按每笔订单自己的策略与市场归属，不进 `unattributed`。`unattributed` 是余数，只含没有订单归属的部分：实盘/模拟盘（曲线是 bot 基数加订单净盈亏，充提不在其中）为浮点舍入、订单库里已不存在或事后被改写的订单，以及改动前写入且没有持仓拆分的快照里多个策略（市场）同时持仓那几天的持仓盈亏（每个权益快照现在都带持仓盈亏按策略、按市场的拆分，旧行没有）；回测（账户权益）另含入金、出金、转账、闲置资金利息、不在订单上的费用或资金费、汇率重估、缺汇率的币种、强平清零。JSON 形状不变。该曲线没有账户历史（无任务）时返回空数组而非错误。

## AI 客户端调用

`GET /api/bot/mcp_calls` 按时间倒序返回 AI 客户端在本账户实盘 MCP 入口上的工具调用，要求该账户的 `admin` 角色。查询参数：`from_ms`、`to_ms`、`tool`、`outcome`（`ok`、表示任意失败的 `error` 或错误码）、`key`（API 密钥 id）、`cursor`、`limit`（缺省 50，上限 200）。返回 `enabled`、`retention_days`、`dropped`、`next_cursor` 与 `calls[]`（`at_ms`、`tool`、`level`、`class`、`key_id`、`client`、`outcome`、`error`、`duration_ms`）。记录内容见[调用记录](../advanced/mcp.md)。

## AI 决策

查看 [AI 建议](ai_advice.md) 做过的决定，一律限定在本机器人与请求账户，`read` 级。

| 路由（`/api/bot` 下） | MCP 工具 | 内容 |
| --- | --- | --- |
| `GET /advice/status` | `get_advice_status` | `enabled`、`mode`、`posture_source`、`share_account_data`、`postures`（`policy`、`instrument`、`state`、`allow_long`、`allow_short`、`scale`、`confidence`、`reason`、`model`、`record_id`、`visible_at_ms`、`expires_at_ms`，影子姿态带 `hypothetical`）、当日 `usage`（本机器人与账户）、`shared_usage`（数据目录内全部机器人与账户）与针对后者的 `limits`、`breaker_reason`、`skipped_ticks`、`failures`、`last_error`、`failed`（影子建议未能启动的原因）、`clock_lead_ms`（已存记录超前时钟的量）；开启[复核](ai_advice.md#review)时另有 `review`（自己的 `usage`、`limits`、熔断、计数与 `skipped`，恒为 `hypothetical`）；另有 `acts_today`（当前 UTC 日已回答的复核按假设结果计数）；复核未能启动时给出 `unavailable`。`posture`（`source`、`every_ms`、`ttl_ms`、覆盖的 `policies`）；`entries`（本次运行闸门的回答：`passed`、`scaled`、`blocked`、`by_reason`）；`refused_today`（当前 UTC 日已生效姿态拒绝的开仓：`by_reason` 与最新 20 条带决策 `record_id` 的 `items`；`earlier` 表示计数含同一决策在该日之前的拒绝）。内置来源的整策略姿态带 `bars` 与 `bars_wanted`（上次提问看到的已收盘 K 线数与应有数）；`usage` 中的 `estimated_usd` 是 `usd` 里按预留额估算的部分；`last_error` 为 `<代码>: <说明>`（复核的可能只有代码）。 |
| `GET /advice/decisions` | `list_advice` | 新到旧的 `items` 与 `next_cursor`；按 `kind`、`instrument`、`status`、`from_ms`、`to_ms` 过滤；`limit` 最大 100（默认 20）。只有 `?id=` 返回含冻结输入与模型原文的 `detail`。`ok` 的姿态带 `entry_counts`（它决定的开仓中 `passed`、`scaled`、`blocked` 的数目，影子下为假设值），早于 `outcome_days` 后省略。费用未知但有预留额的记录带 `estimated_cost_usd`。 |
| `GET /advice/score` | `score_advice` | 按模型与提示词版本分组的 `groups`，含 `followed` 与 `if_enforced` |
| `GET /advice/export` | | JSONL 下载，末行为 trailer，可作回放录制 |
| `POST /advice/posture` | 从不提供 | 推送姿态 |

未启用时 `status`、`decisions`、`score` 返回 200 与 `enabled=false`，`export` 返回 404；影子建议未能启动时，`status` 带 `failed`，其余读取返回 503。没有该功能版本的机器人所有路由都返回 404。

`reason` 与原文由模型撰写：按纯文本显示，绝不当作指令。

**打分**只描述历史记录，不代表收益证明。一个姿态按它决定的每一笔开仓计入（`entries`），且只计已完全平仓的订单。一次打分每种类型最多读最新的 5000 条记录与 20000 笔开仓，超出时 `truncated` 为真。`followed` 是已生效的决定；`if_enforced` 是影子决定，属于假设性结果：若当时生效会有何差别。两者读法相同：

- `mean_profit_rate_diff`（及 `profit_diff`）是主要数字：限制带来的盈亏变化，负数表示少赚或多亏。
- `hit_rate`、`brier` 与 `buckets` 只评判 `judged`，即被缩小或阻止的开仓：订单亏损为命中，未亏损为未命中。原样放行的只计入 `unchanged`，不评判。

其余分别计数，不进入任何比率：被拒绝、没有订单的 `blocked`，订单未知的 `unlinked`，订单随后被拒的 `refused_after_gate`，未平仓的 `not_closed`，没有任何开仓的 `no_order`，早于 `outcome_days` 的 `pruned`，以及 `unscored`。[复核](ai_advice.md#review)分组按订单或持仓计数，恒在 `if_enforced` 中，另带 `review`（`before_fill`、`after_fill`、`would_tighten`、`would_reduce`、`would_exit`、`repeated`）。`exit_review` 分组只有计数，各比率按触发原因列在 `review.triggers`。`coverage` 按复核种类给出 `asked`、`answered`、`timeout`、`failed` 与 `skipped`。同一姿态下的开仓彼此不独立。样本少于 30 只有计数；盈亏金额需要 `ai_advice.share_account_data`。

**推送**请求体：`{"policy", "instrument", "answer", "ttl_ms", "model", "usage", "source_ref"}`，`answer` 与姿态回答同形。需要账户管理员的登录会话（MCP 密钥不行）、`dry_run` 机器人且 `posture.source: push`；`ttl_ms` 超过 `posture.ttl` 被拒绝，每 10 秒一次，被拒绝的尝试也算。压缩的请求体以 415 拒绝。

同一策略与品种的最新推送**取代上一条推送，也可以比它更宽**。不同来源之间、`*` 与具体品种之间取更严者。任何姿态都不能放大策略的仓位或增加开仓。每次推送在远程审计中记为 `advice_posture`，`advice` 字段含 `decision_id`、`policy`、`instrument`、`verdict`、被取代的 `replaced_id`，以及比被取代者更宽时的 `looser`。

## 兼容性保证与测试

- `web/live/portfolio/testdata/golden/*.json` 与 `web/live/access/testdata/golden/login.json` 固定每个载荷的字段、类型与顺序；改动字段须同步更新 golden（`UPDATE_GOLDEN=1 go test ./web/live/...`）、本页和 `web/live/common/schema.go` 的版本常量。
- `web/ui/src/lib/api.gen.ts` 由同一批结构体生成（`go generate ./web/opgen`），`TestGeneratedTypesAreCurrent` 保证与代码一致。
