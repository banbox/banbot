# 12 模型决策核心（llm/advice）

`llm/advice/` 定义模型提议如何影响交易：**模型只提议，代码裁决**。裁决只能收紧风险（入场提议除外，它在代码给定的上限内开仓）；任何失败都没有动作。它是 L1 包，不依赖 `strat`、`biz`、`web` 与任何模型 SDK，模型调用经 `Backend` 接口注入。调用方是模拟盘的建议服务（`runtime/advice_supervisor.go`，见 [05](05_biz_orders_live.md)「AI 建议服务」）、回测回放（`opt/advice_replay.go`）与实盘 API 的决策读接口和姿态推送（`web/live/advice`，见 [08](08_entry_opt_web_rpc.md)），服务与回放经策略闸门（[04](04_strategy_runtime.md)「建议闸门」）生效；逐单复核（`runtime/advice_review.go`）默认只记录与打分，`review.apply` 时经 `strat/engine/review.go` 改动模拟盘订单（只降低风险，见 [04](04_strategy_runtime.md)「复核生效」）；配置段为 `ai_advice`（[01](01_foundation.md)）。真实账户与测试网的进程从不提问。录制经看板 API 导出，没有导出命令。

## 文件地图

| 文件 | 内容 |
|---|---|
| `types.go` | `Kind`、`Point`（`Key`）、`Status`、`Mode`、`Effect`、`Record`、`Usage`、`Budget`、`Query` |
| `validate.go` | `Answer`、`Bounds`、`Verdict`、`Validate`、`Record.Apply` |
| `snapshot.go` | `Snapshot.Freeze`、`Frozen` |
| `prompt.go`、`prompts/`、`schema/` | 内嵌系统提示模板与答案 JSON Schema：`PromptFor`、`Schema` |
| `engine.go` | `Backend`、`Reply`、`Options`、`Engine`（`Ask`、`Decline`、`Push`） |
| `reason.go` | 提议的原因码：`ReasonCode`、`ErrorReason` |
| `describe.go`、`proposal.go` | 价格序列的比例描述（姿态、复核与提议快照共用）；`ProposalInput`/`ProposalSnapshot`、`MaxProposalInput`（8 KiB，超出不提问、不裁剪） |
| `store.go`、`column.go` | `Store` 与 SQLite 实现 `OpenStore` |
| `outcome.go` | `Outcome`：姿态对每笔开仓做了什么 |
| `timeline.go`、`replay.go` | `Timeline`、`Replay`（`LoadReplay`、`Lookup`、`PostureAt`、`Coverage`） |
| `score.go` | `Score`：命中率、10 桶校准、Brier |

## 决策种类与校验

模型只回答一个扁平 JSON 对象，公共字段 `action`、`confidence`（[0,1]）、`reason`（≤300 字符纯文本，内容视为不可信；连续的 `\n` `\r` `\t` 先归一为一个空格再计长，其余控制字符、行/段分隔符、零宽与标签等格式字符一律拒绝。归一后的文本在 `Answer.Reason` 与 `Record.Reason`，展示用它而不是 `response_text`）。`Validate` 全部是硬规则，越界整条作废，不夹取、不修补：未知（即使值为 `null`）/重复/大小写不符的字段、嵌套值、多余内容、非有限数、超过 16 KiB 一律拒绝；已知字段的 `null` 视为缺省；动作不使用的字段必须缺省。

| Kind | action | 字段 | 额外拒绝条件 | 通过后的 `Verdict` |
|---|---|---|---|---|
| `posture` | `normal` `reduce` | `ratio`∈[0,1]、`allow_long`、`allow_short` 均必填 | 两个布尔值须为 true,true | `Ratio`、`AllowLong/Short`；`Allow`=有方向可开且 `Ratio`>0 |
| | `long_only` / `short_only` / `no_new` | 同上 | 须为 true,false / false,true / false,false | 同上 |
| `entry_review` | `accept` | 可带 `stop_price` | 带 `ratio` | `Allow`、`Ratio`=1 |
| | `reduce` | `ratio`∈(0,1]，可带 `stop_price` | | `Allow`、`Ratio` |
| | `skip` | 无 | 带 `ratio` 或 `stop_price` | 零值 |
| `exit_review` | `hold`（保守动作） | 无 | | 零值 |
| | `reduce` | `ratio`∈(0,1)（平仓比例） | | `Allow`、`Ratio` |
| | `exit` | 无 | | `Allow`、`Ratio`=1 |
| | `tighten_stop` | `stop_price` | 不比现有止损更近 | `Allow`、`StopPrice`，`Ratio`=0 |
| `entry_proposal` | `long` `short` | `ratio`∈(0,1]（最大仓位的比例）、`stop_price` | 与 `Bounds.Side` 不符；止损距离不在 `[MinStopDist, MaxStopDist]×RefPrice` 内；两个距离不满足 0<min≤max<1 | `Allow`、`Side`、`Ratio`、`StopPrice` |
| | `none` | 无 | | 零值 |

止损规则：`Bounds.Side` 与正的 `RefPrice` 已知，新止损在亏损一侧（多头低于现价、空头高于现价）。复核必须在 `Bounds.HasStop` 与 `Bounds.NoStop` 中恰好选一个：`HasStop` 要求 `StopPrice` 为现价亏损一侧的正数，`NoStop` 要求 `StopPrice` 为 0；两者都不设、都设或价格不符是输入错误（`error`、零裁决）。提议的止损由模型给出，三者都不得设置。有止损时，入场复核不得更远（相等允许），持仓收紧必须严格更近；`NoStop` 时允许新增。最小止损距离防止按“风险/止损距离”定量的调用方得到荒唐的仓位。复核另有 `Bounds.MinGap`（[0,1)，0 不限）：与现有止损不同的新止损须与 `RefPrice` 相距至少 `MinGap×RefPrice`。`exit_review` 的 `reduce` 要求 `ratio`<1（全平用 `exit`）。品种、杠杆、最大仓位由代码给定。提前平仓算收紧（降低敞口），但可能放弃收益。

读取裁决只用访问器（`Verdict.Ratio` 的含义随 `Kind` 变化）：`EntryScale()`（入场复核与提议）、`CloseFraction()`（持仓复核）、`Scale(side)`（姿态）。返回 `false` 时比例为 0，含义是不开/不平，绝不是“默认仓位”。零值 `Verdict` 表示不开仓、不平仓、不动止损。

## 调用、记录与预算

`Engine.Ask(ctx, point, prompt, snapshot, bounds, deadline)` 返回 `(Record, Verdict)`，不 panic、不重试，在截止时间前返回（失败记录另有两次各 2s 的写入宽限）：

1. 交叉检查输入：policy、instrument 非空且为合法 UTF-8；提示的 `ID` 等于 `Kind`；复核要求 `point.Side == bounds.Side` 且为 long/short。不符记 `error`，不调用模型。
2. `Snapshot.Freeze` 生成规范化 JSON（叶子只能是 nil、布尔、字符串、有限数；nil 与空 map/slice 相同；≤256 KiB）。`MarketHash` 覆盖时间与行情，`AccountHash` 覆盖账户与上限。用户消息是 `{decision, bounds, data}`，整条是数据；账户名与 policy 不发给模型，复核与提议的 `tag` 只进记录、不进消息。
3. `ctx` 已取消记 `abandoned`、截止已过记 `expired`，均不计费。`Store.Reserve` 检查预算并写 `pending`；写不进就不调用模型。占用完成后重新计算剩余时间。
4. 调用 `Backend`，到截止停止等待（即使后端不理会 ctx）。只有 `StopReason=="stop"` 的回答才解析：`refusal`→`refused`，其他→`invalid`。
5. `Store.Finish` 在写事务内取 `visible_at_ms`。裁决只有在 `visible_at_ms < 截止` 时有效；事务内或提交后发现迟了，返回零裁决并把记录置为 `expired`。写不进则重试一次（`Decline` 等不提问的记录同样重试）；仍失败则丢弃裁决、记一条错误日志、计入 `Engine.StoreFailures()`，并经 `Store.KeepUnstored` 保留记录的最终状态（原为 `ok` 的改为 `error`，理由 `not stored: …`），库恢复可写后补写。

**计费规则**：提问前按最大可能用量占用预算（`Charge`）。得到用量后改为实际值；`Backend` 返回 `CallError{Free: true}`（没有建立连接，或 4xx 拒绝且未报告用量）时全部释放并记 `cost_usd=0`；超时、连接中断、5xx 与其余情况可能已被处理，保留占用。费用未知的记录 `cost_usd` 为空，其 `charge.usd` 是估算；合计中 `Usage.EstimatedUSD`（`estimated_usd`）是 `USD` 里没有对应已知费用的部分。`Record.Error` 以 `CallError.Code` 开头，`ErrorCode` 只存在于 `Ask` 返回的记录中，不落库。

引擎时间戳在时钟回拨不超过 `MaxClockLeadMS`（60 秒）时停在最大值，重启后从库中最新记录续上（领先更多的忽略）。回拨更多说明先前的时钟是错的：`nowMS` 改从当前时钟继续并告警一次，跨越校正的提问与推送记 `expired`，领先量保留在 `ClockLeadMS`；调用方用时间轴的 `Forget` 丢弃错误时钟下的姿态，否则它们会一直遮住较新的回答。状态：`ok`、`timeout`、`invalid`、`refused`、`error`、`over_budget`、`expired`、`abandoned`；`stale`、`miss` 供调用方使用。

错误与日志文本先脱敏：先按原文删除 `Options.Secrets`（API 密钥等应在此列出），再按模式删除凭据样式的内容；后端 panic 在闭包内恢复后脱敏记录。`Model` 名与 `SourceRef` 有长度上限。

预算按 UTC 日：调用次数、token 数、可选美元额度（需要单价）。发起前按“请求每字节一个 token + 1024 固定开销 + `MaxTokens`（默认 4096，推理模型的思考计入其中）”预占，拿到用量后换成实际值；用量未知或输入 token 为 0 时保留预占值；负数或单项超过 1000 万视为异常，记 `error`。实际用量超出预占即关闭当日。检查与占用在一个写事务内（`Store.Reserve` 是接口的一部分），多进程、多连接共用一个库文件也不超额。超限记 `over_budget` 且不计费。`Engine.Estimate` 返回某个决策点的最大可能用量（即预占值）；`Ask` 返回记录的 `Sent` 表示模型确实被调用过（不落库）。预算分三类（`Kind.Class`）：`posture`、`review`（入场复核、持仓复核）与 `propose`（提议开仓），`Reserve` 只统计同类记录，各类互不占用；`Engine.AskWithin` 对单次提问再取一个更小的上限（逐字段取小）。`ClassUsage` 按类统计；`NewEngine(ctx, …)` 把遗留 `pending` 改为 `abandoned`，占用保留。

`OpenStore(ctx, path)`（约定 `<datadir>/advice/advice.sqlite`）使用 WAL：一个写连接，读（`List`、`Export`、`Usage`）走独立连接，不阻塞写；忙等待随 ctx 结束。表 `decisions`（列名同 JSONL 字段，`charge_*` 对应 `charge`）与按哈希去重的 `prompts`。`identity` 列标明写入记录的运行（`Options.Identity`，查询用 `Query.Identity`），没有它的旧记录为空；同一个库可由多个机器人与账户共用。`Usage` 合计全部运行（预算以它为准），`RunUsage` 只计一个。`counts.go` 的 `EffectCounts`（按决策统计它决定的开仓）与 `CountsSince`（自某时起被拒绝的开仓与复核结果）是看板用的只读计数，按运行身份与账户连接 `decisions`。`Mark` 只改 `ok` 记录，`passed`/`reduced`/`blocked` 之间只升不降（SQL 内比较，重启后同样成立），`effect` 限定枚举，`order_id` 只能配 `passed/reduced/exited/stop_moved` 且不会被空值覆盖；`Engine` 只写 `effect=none`。`Push` 把外部算好的姿态按同一校验落库（`mode=push`，影子引擎记 `shadow`），TTL 不得超过 `PostureTTL`（本身 ≤ `MaxPostureTTL`），不占预算；`model` 与 `source_ref` 须为不含换行与不可见字符的纯文本（`PlainText`），提供方返回的模型名去掉这类字符。时间戳接续本运行最新的记录；超前时钟 `MaxClockLeadMS`（60 秒）以上的不接续，由 `ClockLeadMS()` 报告。

一条姿态决定许多开仓，所以它与订单的关联不在记录中，而在表 `outcomes`：每笔开仓一行 `{id, record_id, at_ms, last_ms, count, instrument, side, act, ratio, reason, hypothetical, order_id, history_key}`，`act` 为 `passed`/`reduced`/`blocked`。复核的行另有 `trigger`（列 `trigger_kind`：`entry`/`cadence`/`adverse`/`apply`）、`quote`（回答到达时的平仓价）与 `held`（回答到达时仍持有的比例，两者同一次读取），`act` 还可为 `exited`/`stop_moved`（仅限带 `trigger` 且 `hypothetical` 的行，或 `apply` 行），`apply` 行另可为 `stop_held`；持仓复核的 `ratio` 是会平掉的比例。`apply` 行（`TriggerApply`）记录 `review.apply` 实际做了什么：`act` 是动作，什么都没做为 `dropped` 且 `reason` 说明原因，`ratio` 是订单剩余比例，`shadow` 下为 `hypothetical`；它不计入 `CountsSince` 的拒绝与复核数。旧库在打开时逐列补齐。`AddOutcomes` 在一个事务内写入多行并补上订单（`OrderRef`：策略所见的订单 ID，与历史库中该订单的 `archive_key`）；已有的行与订单不会被改写。`Outcomes(query, limit)` 取所选记录的行，新的在前。已生效的拒绝不会有订单，故同一记录、品种、方向与原因的拒绝合为一行（`count` 与首末时间）；影子的“本会拒绝”仍会成为订单，每笔一行，行数随订单数增长，到保留期为止。`PruneOutcomes(identity, account, before)` 分批删除该运行（及该账户无身份记录）末次时间过早的行。它不进入导出，也不参与回放。

### 提议的原因码与不提问的决定

`entry_proposal` 记录凡未带来开仓的都能用 `ReasonCode(record)` 查到原因：回答 `none` 为 `model_none`；否则取 `Record.Error` 开头的 `<码>: `（仅提议加前缀，其他种类的错误文本不变）。回答违反规则时为 `bad_json`、`bad_field`、`bad_common`（`confidence`/`reason`）、`bad_action`、`bad_ratio`、`bad_stop_side`、`bad_stop_distance`、`bad_side`、`extra_field`、`incomplete`；调用失败带 `CallError.Code`；其余为状态名（`timeout`、`expired`、`refused`、`error`、`over_budget`、`abandoned`）。

代码决定不提问时（队列满、熔断等）用 `Engine.Decline(ctx, point, prompt, snapshot, bounds, deadline, status, code)` 记录：输入与哈希齐全、不计费、没有裁决，回放因此命中这条记录并重复“不开仓”，而不是报缺失。`status` 只能是失败状态，否则记 `error`。

### 提议的输入与回放

提议的请求由 `biz/aientry.Request` 从 `engine.ProposalQuestion` 生成（模拟盘提问方与回放共用；回答裁决共用 `aientry.Answer`/`Resolve`）：价格只发比例描述，成交量只发与均值的比和偏离，策略 `facts` 保留 8 位有效数字，账户只发回撤与可用比例（`share_account_data` 才发金额），另有可开方向。

`Replay.Proposal(point, frozen)` 按决策点与输入查找，不看时刻：行情哈希相同的生效记录中账户相同者为 `Exact`，否则 `Drifted`；只有失效记录为 `NotInForce`；否则 `Miss`。

## 姿态时间轴与回放

姿态状态 `PostureState`：`PostureNone`、`PostureActive`、`PostureExpired`、`PostureNotYetVisible`。**生效模式下 `PostureActive` 以外一律禁止开新仓。**

`Timeline`（每账户一个）只接受 `ok` 的 `paper`/`push` 姿态记录；影子记录只能进 `ShadowTimeline`（仅供报告）。按 policy × instrument × 来源（引擎自身/推送）各保留最新一条，新旧按 `asked_ms` 再按 `visible_at_ms` 比较；`visible_at_ms ≤ now < expires_at_ms` 时有效。失败的一轮不覆盖旧姿态。同一来源内最新一条就是该来源当前的看法，直接取代旧的，也可以更宽（`Replaced` 给出被取代的，`Verdict.Looser` 判断是否更宽）。同时有效的具体品种与 `*`、引擎与推送，取全部都允许的部分（`Ratio` 取小、到期取早）；ID、理由与模型取自限制最严的那条，`AtSide` 按一个方向、`At` 按两个方向合计。“只收紧”是相对策略而言：任何姿态组合都不会使比例大于 1，也不会放开策略或账户限制所禁止的方向，但后一条姿态可以比前一条宽。

`Export` 末行是尾标：记录数与全部记录行的 SHA-256。`LoadReplay` 要求尾标、数量与摘要相符、ID 不重复、单账户、单一身份；对每条 `ok` 记录按回答原文与输入中的 `Bounds` 重新校验并与存储裁决取交集，拒绝时间区间不成立（须 `asked ≤ answered ≤ visible < expires`，姿态有效期 ≤ `MaxPostureTTL`=24h）的记录；非 `ok` 记录的裁决清零。这能发现截断、损坏、自相矛盾与随手修改，不能防止重新计算摘要的伪造：录制的可信度取决于来源。

`Replay.Lookup(point, frozen, nowMS)` 只考虑 `visible_at_ms ≤ now < expires_at_ms` 的记录（复核与提议的 `expires_at_ms` 是当时的截止时间），返回 `Exact`、`Drifted`（账户哈希不同）、`NotInForce`（有记录但此刻不可用）或 `Miss`（无记录或行情不同）；后两者不带记录。同键多条时取最早一次（账户相同者优先），后来的提问不覆盖它。查询时刻是决策时刻加录制延迟：`pt.BarEndMS + Delay(pt)`。复核与提议**必须**用 `Record.Apply(当前 Bounds)` 取裁决：录制时的止损对回放中的持仓可能是放宽；`Apply` 对任何种类都重新校验回答并与存储裁决取交集。`PostureAt`/`PostureAtSide` 规则同 `Timeline`（计入所有模式），新姿态过期后不回退到更早的；`Coverage` 给出首条可见到最后到期的区间。

## 扩展与修改

- 改提示文字必须改该种类的 `promptVersions` 项并换版本文件，`TestPrompts` 固定文本哈希。
- 答案 Schema 由 `schema_test.go` 的结构生成：`UPDATE_ADVICE_SCHEMA=1 go test ./llm/advice/ -run TestSchema`。Schema 不含数值与长度约束（并非所有提供方支持），由 `Validate` 执行。
- 放宽任何校验前确认 `FuzzValidate` 的不变量仍成立。
- 自定义 `Store` 必须在 ctx 结束时放弃、让读不阻塞写，并在写事务内执行 `Finish` 的 `stamp` 与 `Reserve` 的预算检查；`KeepUnstored` 不得阻塞，保留的记录须在 `List`/`Export` 之前尽力写入。

## 已知限制与设计取舍

- 同一决策点不去重；调用方用 `Seq` 区分同键的多次提问。
- 忽略 ctx 的后端在超时后其 goroutine 继续运行，直到自行返回。
- `KeepUnstored` 的记录只在内存（最多 256 条），在下一次成功的 `Finish`、`List` 或 `Export` 时补写（读最多多等 200ms）；进程结束前一直写不进，库里仍是 `pending`，下次启动改为 `abandoned`。
- 提交本身跨过截止、且随后的置 `expired` 写入也失败时，库中会留下调用方未采用的 `ok` 记录（写错误日志）；记录内的时间都早于截止，回放无法识别它。
- `Export` 与 `Limit=0` 的 `List` 把匹配记录全部读入内存；决策记录不自动清理；`outcomes` 按 `ai_advice.outcome_days` 清理，更早的姿态在打分中计为 `pruned`。
