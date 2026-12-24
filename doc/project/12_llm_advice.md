# 12 模型决策核心（llm/advice）

`llm/advice/` 定义模型提议如何影响交易：**模型只提议，代码裁决**。裁决只能收紧风险（入场提议除外，它在代码给定的上限内开仓）；任何失败都没有动作。它是 L1 包，不依赖 `strat`、`biz`、`web` 与任何模型 SDK，模型调用经 `Backend` 接口注入。当前没有调用方：配置、策略闸门、模拟盘接线与界面都不在本包内。

## 文件地图

| 文件 | 内容 |
|---|---|
| `types.go` | `Kind`、`Point`（`Key`）、`Status`、`Mode`、`Effect`、`Record`、`Usage`、`Budget`、`Query` |
| `validate.go` | `Answer`、`Bounds`、`Verdict`、`Validate`、`Record.Apply` |
| `snapshot.go` | `Snapshot.Freeze`、`Frozen` |
| `prompt.go`、`prompts/`、`schema/` | 内嵌系统提示模板与答案 JSON Schema：`PromptFor`、`Schema` |
| `engine.go` | `Backend`、`Reply`、`Options`、`Engine`（`Ask`、`Push`） |
| `store.go`、`column.go` | `Store` 与 SQLite 实现 `OpenStore` |
| `timeline.go`、`replay.go` | `Timeline`、`Replay`（`LoadReplay`、`Lookup`、`PostureAt`、`Coverage`） |
| `score.go` | `Score`：命中率、10 桶校准、Brier |

## 决策种类与校验

模型只回答一个扁平 JSON 对象，公共字段 `action`、`confidence`（[0,1]）、`reason`（≤300 字符纯文本，视为不可信）。`Validate` 全部是硬规则，越界整条作废，不夹取、不修补：未知/重复/大小写不符的字段、嵌套值、多余内容、非有限数、超过 16 KiB 一律拒绝；`null` 视为缺省；动作不使用的字段必须缺省。

| Kind | action | 字段 | 额外拒绝条件 | 通过后的 `Verdict` |
|---|---|---|---|---|
| `posture` | `normal` `reduce` | `ratio`∈[0,1]、`allow_long`、`allow_short` 均必填 | 两个布尔值须为 true,true | `Ratio`、`AllowLong/Short`；`Allow`=有方向可开且 `Ratio`>0 |
| | `long_only` / `short_only` / `no_new` | 同上 | 须为 true,false / false,true / false,false | 同上 |
| `entry_review` | `accept` | 可带 `stop_price` | 带 `ratio` | `Allow`、`Ratio`=1 |
| | `reduce` | `ratio`∈(0,1]，可带 `stop_price` | | `Allow`、`Ratio` |
| | `skip` | 无 | 带 `ratio` 或 `stop_price` | 零值 |
| `exit_review` | `hold` | 无 | | 零值 |
| | `reduce` | `ratio`∈(0,1]（平仓比例） | | `Allow`、`Ratio` |
| | `exit` | 无 | | `Allow`、`Ratio`=1 |
| | `tighten_stop` | `stop_price` | 不比现有止损更近 | `Allow`、`StopPrice`，`Ratio`=0 |
| `entry_proposal` | `long` `short` | `ratio`∈(0,1]（最大仓位的比例）、`stop_price` | 与 `Bounds.Side` 不符；止损距离超过 `MaxStopDist×RefPrice`；`MaxStopDist` 不在 (0,1) | `Allow`、`Side`、`Ratio`、`StopPrice` |
| | `none` | 无 | | 零值 |

止损规则：`Bounds.Side` 与正的 `RefPrice` 已知，新止损在亏损一侧（多头低于现价、空头高于现价）；入场复核不得比 `Bounds.StopPrice` 远（相等允许），持仓收紧必须严格更近；没有现有止损时允许新增。品种、杠杆、最大仓位由代码给定，模型无从指定。`Verdict` 零值表示不开仓、不平仓、不动止损。提前平仓算收紧（降低敞口），但可能放弃收益。

## 调用、记录与预算

`Engine.Ask(ctx, point, prompt, snapshot, bounds, deadline)` 返回 `(Record, Verdict)`，不 panic、不重试：

1. `Snapshot.Freeze` 生成规范化 JSON（叶子只能是 nil、布尔、字符串、有限数；≤256 KiB）。`MarketHash` 覆盖时间与行情，`AccountHash` 覆盖账户与上限。用户消息是 `{decision, bounds, data}`，整条是数据；账户名与 policy 不发给模型。
2. 占用预算并写入 `pending` 记录；写不进就不调用模型。
3. 调用 `Backend`，到 `deadline` 停止等待（即使后端不理会 ctx）。只有 `StopReason=="stop"` 的回答才解析：`refusal`→`refused`，其他→`invalid`。
4. 写回结果；`visible_at_ms` 是落库时刻。写不进则丢弃裁决。

状态：`ok`、`timeout`、`invalid`、`refused`、`error`、`over_budget`、`expired`（发起前已过期）、`abandoned`（取消或进程遗留）；`stale`、`miss` 供调用方使用。错误文本先脱敏。

预算按 UTC 日：调用次数、token 数、可选美元额度（需要单价）。发起前按 `MaxTokens`（默认 4096，推理模型的思考计入其中）`+ 输入字节/3` 预占，拿到用量后换成实际值；用量未知保留预占值。SQLite 实现在一个写事务内检查并占用，多进程共用一个库文件也不超额。超限记 `over_budget` 且不计费。`NewEngine` 把遗留 `pending` 改为 `abandoned`，占用保留。

`Store` 落在调用方给定的路径（约定 `<datadir>/advice/advice.sqlite`）：表 `decisions`（列名同 JSONL 字段，`charge_*` 对应 `charge`）与按哈希去重的 `prompts`。`Mark` 回填 `effect`、`order_id`；`Engine` 只写 `effect=none`。`Push` 把外部算好的姿态按同一校验落库（`mode=push`），TTL 不得超过 `PostureTTL`，不占预算。

## 姿态时间轴与回放

`Timeline`（每账户一个）只接受 `ok` 的姿态记录，按 policy × instrument 保留最新一条，`visible_at_ms ≤ now < expires_at_ms` 时有效；失败的一轮不覆盖旧姿态。具体品种与 `*` 同时有效时取两者都允许的部分（`Ratio` 取小、到期取早），消费方读 `Record.Verdict`。

`Replay` 读取单账户的 JSONL 导出。`Lookup` 按 `Point.Key()`（不含账户名）查：行情哈希不同或无记录为 `Miss`，账户哈希不同为 `Drifted`，否则 `Exact`；同键取最后一次。复核与提议**必须**用 `Record.Apply(当前 Bounds)` 取裁决：录制时的止损对回放中的持仓可能是放宽。`PostureAt` 规则同 `Timeline`，新姿态过期后不回退到更早的；`Coverage` 给出首条可见到最后到期的区间，区分录制内空档与未录制。

## 扩展与修改

- 改提示文字必须改 `promptVersion` 并新增版本文件，`TestPrompts` 固定文本哈希。
- 答案 Schema 由 `schema_test.go` 的结构生成：`UPDATE_ADVICE_SCHEMA=1 go test ./llm/advice/ -run TestSchema`。Schema 不含数值与长度约束（并非所有提供方支持），由 `Validate` 执行。
- 放宽任何校验前确认 `FuzzValidate` 的不变量仍成立。

## 已知限制与设计取舍

- 同一决策点不去重；调用方用 `Seq` 区分同键的多次提问。
- 忽略 ctx 的后端在超时后其 goroutine 继续运行，直到自行返回。
- `Export` 与 `Limit=0` 的 `List` 把匹配记录全部读入内存；记录不自动清理。
