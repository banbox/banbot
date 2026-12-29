---
title: "AI 建议（实验）"
---

`ai_advice` 让一个大语言模型对“现在是否适合开新仓”发表意见，由代码决定如何执行。它是**实验功能**：只面向回测回放与模拟盘，不能用于真实账户或交易所测试网；它不代表能提高收益，也没有任何这方面的证据。

:::caution
请先用 `shadow` 只记录、不影响交易。`paper` 是**取不到姿态即拒绝新开仓**：模型不可用、预算用尽或没有近期行情时，上一个姿态到期后，经过闸门的开仓一律被拒，直到有新的姿态。有些开仓不经过闸门，见[模型能做什么](#gate)。
:::

## 模型能做什么 {#gate}

模型给出的是**市场姿态**：允许开多、允许开空，以及新仓位的比例（0 到 1），并带有效期。对每一笔新的开仓，姿态只有三种结果：

- **放行**：与没有 AI 时完全相同。
- **缩小**：数量乘以比例，然后重新检查最小下单量；不足最小下单量的按平常的原因码拒绝。
- **拒绝**：方向不被允许、比例为 0，或没有有效姿态。

模型只会收紧**策略所要的**；后一个姿态完全可以比前一个更宽。

它不能放大仓位，不能改价格、止损、杠杆或品种，也不能自己下单。缩小后的数量在成交时是上限，策略再往订单里写别的数量或金额也不会超过它。方向同样固定：策略改了挂单的方向，该单在将要成交时以 `advice_direction` 拒绝。比例作用于**每一笔开仓，而不是总敞口**：把仓位拆成多笔开仓的策略，每一笔都会缩小，但姿态不限制它们的总和。以下行为与 AI 完全无关，AI 不可用时照常进行：

- 已有订单的止损、止盈、追踪止损，以及策略主动平仓；
- 强平与账户停机；
- 引擎在连续合约换月时的续仓，以及由人决定的开仓：管理员自己的 `force_enter`，或 AI 客户端申请、管理员输入密码逐笔批准的 `force_enter`。审批规则只限定可以申请什么，从不自行执行 `force_enter`；
- 先前已接受的限价或触发入场单：它继续挂着，**姿态变为 `no_new` 之后仍可能成交**。不希望如此时由策略自行撤单。

换月策略为 `manual` 时，策略在新合约上开的仓（包括 `Orders().RollEntry`）对闸门来说是新的开仓。因此姿态拒绝开仓时，仓位可能在换月处终止：旧合约已平，新合约没有开出。

[信号脚本](./live_trading.md)的开仓与策略开仓一样经过闸门，按承载策略的姿态处理：启用脚本或脚本预授权规则都不等于人工批准它的每一笔开仓。

以下完全不经过闸门：机器人接管的外部持仓、重启后重新发送的已接受开仓，以及因子与统计套利引擎。

被拒绝的开仓会触发 `EvtOrderRejected` 事件，并计入报告的 `rejectCounts`：

| 原因码 | 含义 |
| --- | --- |
| `advice_direction` | 姿态不允许该方向，或策略改了挂单的方向 |
| `advice_stale` | 没有有效姿态（过期、提问失败、尚未得到回答，或录制中有空档） |
| `advice_scale_zero` | 允许该方向，但比例为 0 |
| `advice_miss` | 回放：录制不覆盖该时刻 |
| `advice_invalid` | 闸门没有给出可用的答复 |
| `advice_cooldown` | [`review.apply`](#review_apply) 刚否决或平掉过同方向的订单 |

只有时序策略（`time_series`）受约束。同一次运行中有 `factor` 策略时，`replay` 回测拒绝启动，请单独回测时序策略。

## 模式

| `mode` | 回测 | `env: dry_run` | `env: prod` / `test` |
| --- | --- | --- | --- |
| `off`（默认） | 不参与 | 不参与 | 不参与 |
| `replay` | 按录制执行 | 拒绝启动 | 拒绝启动 |
| `shadow` | 等同 `off`，报告注明 AI 未参与 | 只记录：本会如何处理每笔开仓，订单与 `off` 相同，建议服务未能启动时也是（见状态中的 `failed`） | 拒绝启动 |
| `paper` | 等同 `off`，报告注明 AI 未参与 | 约束新开仓；没有有效姿态时拒绝经过闸门的开仓 | 拒绝启动 |

启动时的拒绝对所有交易进程有效，包括混合了 `time_series` 与 `factor` 策略的运行。

省略 `ai_advice` 段或设为 `off` 时不绑定闸门，订单与权益和没有此功能时一致。

## 在模拟盘中使用 {#paper}

下面是一份完整的模拟盘配置，只用公开行情，不需要交易所密钥；所有私密值都引用环境变量。已有配置只需加入 `name`、`llm_models` 与 `ai_advice`。

```yaml title="advice.yml"
name: my-bot                       # paper 必填；每个机器人各不相同
env: dry_run
markets:
  crypto: {venue: binance, type: linear}
base_currency: USDT
pairs: ['BTC/USDT:USDT', 'ETH/USDT:USDT']
wallet_amounts: {USDT: 10000}
stake_amount: 500
leverage: 2
run_policy:
  - {name: 'examples:ma_cross', engine: time_series, run_timeframes: [1m]}   # 内置示例
accounts:
  user1: {}
database:
  db_type: timescale
  url: ${BOT_DATABASE_URL}
  auto_create: true
api_server:
  enable: true
  bind_ip: 127.0.0.1
  port: 8001
  jwt_secret_key: ${BOT_JWT_SECRET}
  users:
    - {user: user1, pwd: '${BOT_PASSWORD}', acc_roles: {user1: admin}}
llm_models:
  advisor:
    name: your-model-id
    api_key: ${ADVISOR_API_KEY}
    base_url: ${ADVISOR_BASE_URL}   # 如 https://your-provider/v1
ai_advice:
  mode: shadow                     # 确认无误后再改为 paper
  model: advisor
  posture:
    every: 1h
    ttl: 2h                        # 至少为 every 的两倍
  budget:
    calls_per_day: 100
```

```sh
export BOT_DATABASE_URL='postgresql://user:password@127.0.0.1:5432/banbot?sslmode=disable'
export BOT_JWT_SECRET="$(openssl rand -base64 48)" BOT_PASSWORD='<12个字符以上>'
export ADVISOR_API_KEY='...' ADVISOR_BASE_URL='https://your-provider/v1'
./bot trade --datadir "$PWD/data" --no-default --config advice.yml
```

机器人会自行把交易品种的已收盘 K 线采集入库，无需先下载。模型只看到已采集的部分：每个品种最多 48 根，因此**最初几问看到的更少**。已收盘 bar 不足 5 根或最新 bar 过旧的品种不计入，一个品种都不剩时不提问（`no_data`）。此前为同一品种与周期下载的 K 线同样有效，只要接续到当前。

登录并查看状态，`X-Account` 为账户名：

```sh
TOKEN=$(curl -sS http://127.0.0.1:8001/api/login -H 'Content-Type: application/json' \
  -d "{\"username\":\"user1\",\"password\":\"$BOT_PASSWORD\"}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["token"])')
curl -sS http://127.0.0.1:8001/api/bot/advice/status -H "X-Authorization: Bearer $TOKEN" -H 'X-Account: user1'
curl -sS 'http://127.0.0.1:8001/api/bot/advice/decisions?limit=5' -H "X-Authorization: Bearer $TOKEN" -H 'X-Account: user1'
```

`/advice/score` 与 `/advice/export` 用法相同，也有对应的 MCP 工具，见[看板 API](./dashboard_api.md#ai-决策)。`/advice/export` 下载的记录可直接作回测录制。

### 看懂看板页面 {#dashboard}

实盘看板的 **AI 决策** 页（`/dash/advice`）展示所选账户的同一批数据。

- **状态**：模式、姿态来源、各策略与品种的姿态及剩余时间、今日调用次数、token 与费用（上限由使用同一数据目录的所有机器人共享）、暂停提问的原因、跳过的节拍、失败次数与时钟超前量。`shadow` 模式固定提示“不强制任何决定”。未启用时显示起步配置。
- **决策记录**：新记录在前，含实际影响（影子记录为“未生效”）、耗时与费用；可按类型、品种、状态过滤，展开查看冻结输入、模型原文和校验结果。“影响”取对某笔开仓记录到的最强作用，姿态行另显示它决定的开仓中放行、缩小、拒绝各多少笔。
- **AI 提议开仓**（仅开启 `propose` 时）：本次运行的提问、回答、失败、开仓订单数与按原因的未开仓数，见[在模拟盘中试用](#propose_paper)。
- **今日被拒开仓**：`paper` 模式下按原因列出当日（UTC）被 AI 建议拒绝的开仓，可跳到造成拒绝的决策。
- **打分**：按模型与提示词版本分组，先给出限制措施带来的盈亏差，再给命中率与 Brier 分数（评价样本达到 30 才有）。实际生效与“若生效”（假设值）分开展示。打分只描述过去的模拟决策，不能作为未来收益的证据。
- **逐单复核**：`review.apply` 开启时显示已执行的动作与未改动订单的回答；开关（或“复核未能启动”及原因，市场姿态不受影响）、自己的用量与适用上限、熔断、计数、跳过原因（含队列丢弃）、当日结果与打分，全部为假设值。覆盖表按类型列出提问、已回答、超时、失败与跳过数。持仓复核的打分按触发原因（`cadence` / `adverse`）分开，从不合并。开仓限制仅在订单亏损时算命中；持仓复核在按回答时报价离场优于实际离场时算命中；成交或离场之后才到的回答不计分。
- **错误与费用**：末次错误附带处理提示（密钥错误、模型不存在、接口无法连接等）；估算的费用一律标注；姿态看到的 K 线少于应有数时会注明。
- **原因代码**：页尾列出被拒开仓在日志与订单事件中使用的 `advice_*` 代码及含义。
- **推送姿态**：仅账户管理员可见，且机器人为 `shadow` 或 `paper`、`posture.source: push`。新推送会取代上一条，即使更宽松。
- **导出 JSONL**：回测回放使用的录制文件。

模型写的内容一律按纯文本显示。

启动时先问一轮，之后按 `every` 对每个策略各问一次，每次最多等 2 分钟。**重启后**，若本机器人上一个姿态的有效期超过下一次定时提问，启动时不再提问。回答从得到时起生效，到 `ttl` 为止；失败的提问不改变上一个姿态。

**任何**一问失败后，都会隔 30 秒、再隔 2 分钟、8 分钟各补问一次。仍然失败而上一个姿态尚未到期时，在它到期前约 2 分钟与到期时再各问一次，之后按同样间隔补问。补问会占用当天定时提问所需的次数时，不再补问。

`ttl` 请至少为 `every` 的两倍，不足时启动会告警：某一问失败或回答较晚时，只剩 `ttl` − `every` 的时间取得新姿态，否则 `paper` 开始拒绝开仓；两者相等时，仅回答的耗时就会留下空档。

**提问失败时**，日志与状态中的 `last_error` 以 `<代码>: <说明>` 给出原因：`unauthorized`（所指 `llm_models` 条目的密钥被拒绝）、`forbidden`、`payment_required`、`model_not_found`、`not_found`（检查 `base_url`）、`bad_request`、`rate_limited`、`unreachable`、`timeout`、`provider_error`、`bad_response`、`invalid_answer`（模型的回答不是姿态）、`refused`、`no_data`。两处都不含密钥与 URL。

**模型看到什么**：品种代码、周期，最近 48 根已收盘 bar 的收益率、波动、区间位置和其余数值列的相对变化，全部品种的涨跌比例，持仓的方向、相对权益的敞口与盈亏比例及总敞口与净敞口，权益与峰值之比，策略可开的方向、`every` 与 `ttl`。**默认不发送金额**；`share_account_data: true` 才会发送权益、可用资金、币种与各持仓的成本和盈亏。不发送密钥、账户名、策略名、策略源码、新闻，也不会把模型以前写的理由再发给它。这些数据会送到你配置的模型提供方。

**费用**：**每个策略在每个账户上**每天 24 小时 ÷ `every` 次调用，另加失败后的补问。`budget` 按 UTC 日限制调用、token 与（需要单价的）美元；用尽后当天不再提问，**`paper` 从上一个姿态到期起拒绝开仓，直到 UTC 零点后再次得到回答**。默认上限为 200 次与 300,000 token，并非总是够用：

- `every: 5m` 时一个策略一个账户每天需要 288 次。`calls_per_day` 须为失败与重启留出余量：比一天的提问数多四分之一，再为每个策略与账户加 3 次（`every: 1h` 时为 33 次而不是 24 次）。不足时 `paper` 拒绝启动，`shadow` 记告警。每个机器人只检查自己：多个机器人共用数据目录时，请把各自所需相加。
- 描述 20 个品种的一问约预留 17,000 token，事后只按实际用量计。提供方不返回用量时按预留全额计，300,000 token 约够 17 问。失败的提问，若提供方不可能处理过，则**不计费**：没有建立连接，或请求被拒绝（HTTP 4xx 且未报告用量）。超时、连接中断或 HTTP 5xx 时可能已处理，仍按预留计；此时单条决策的费用未知，当天的美元合计以估算值计入。按已得回答推算一天会超过 `tokens_per_day` 时，日志中有告警。

**一个数据目录中的多个机器人**共用存储与这份预算：一个可能替所有人用完，见状态中的 `shared_usage`。其余一切按机器人的 `name` 与账户分开：不会执行、显示、打分或导出别的机器人的姿态。因此请给它们不同的名称；`name` 与账户名都相同的两个机器人无法区分。没有 `name` 时 `paper` 拒绝启动；`shadow` 记告警，因为它的记录会与其他未命名的机器人混在一起。改名后历史从头开始，没有机器人标识的记录不属于任何机器人。重启后只接续自己在同一模型下的姿态。

**保留**：决策记录不会自动删除；姿态对每笔开仓的处理结果保留 `outcome_days` 天（默认 180），更早的不再参与打分。`shadow` 模式下每笔开仓一行。

**外部推送**：`posture.source: push` 时不调用模型也不需要 `model`，由你的程序经 `POST /advice/posture` 推送姿态，有效期不超过 `ttl`。最新一条就是你的程序当前的看法：它**取代上一条，也可以更宽**，审计会注明。只有不同来源之间、`*` 与具体品种之间才取更严者。与所有姿态一样，它不能放大策略的仓位或增加开仓。

**时钟错误**：时钟曾经超前、被往回校正一分钟以上时，错误时间下的姿态会被丢弃，运行中与重启后都如此。下一次提问或推送带来新姿态，在此之前 `paper` 拒绝开仓，最长一个 `every`。校正时正在回答的提问作废。记录仍保留，状态中的 `clock_lead_ms` 显示它们超前多少，直到时钟追上。

## 逐单复核 {#review}

`ai_advice.review` 让模型对模拟盘的单个订单说出它**会**怎么做。**默认不改变任何东西**：`shadow` 与 `paper` 下都不会动订单、数量、止损或平仓。每个回答都按假设记录并打分。[`review.apply`](#review_apply) 是可选开关，让回答降低模拟盘订单的风险。

- `entries: true`：新开仓成为订单后，它会保留、缩小还是拒绝，或收紧止损？
- `exits_every`：对每个未平持仓，从开仓起按此间隔提问；持仓朝不利方向运行时（到止损距离一半；无止损时为单根 bar 波动率的三倍）再问一次：继续持有、收紧止损、减仓还是平仓？

```yaml
name: my-bot                 # 开启 review 时必填
ai_advice:
  mode: shadow               # 或 paper；只有 review.apply 在两者中行为不同
  model: advisor
  review:
    entries: true
    exits_every: 4h          # 15m 到 24h；省略则不问持仓
    deadline: 20s            # 5s 到 60s
    model: reviewer          # 可选：独立密钥的 llm_models 条目；省略沿用 model
    budget:
      calls_per_day: 150     # 默认
      tokens_per_day: 400000 # 默认
      usd_per_day: 4         # 默认（需要 price_in 与 price_out）；0 为不限
```

并非每个订单都会提问：短于 5 分钟的周期、辅助序列回调中的开仓、`paper` 中被姿态拒绝的开仓都不问；同一策略、品种、方向每根 bar 至多问一次开仓（且至少相隔 15 分钟）；同一持仓每天至多 12 次。未问的按种类与原因计入状态的 `review.skipped`。来不及、没预算或没数据的提问直接丢弃，不会排队等以后再问。`shadow` 中订单是真实的，影子姿态会拒绝的开仓照样复核；告诉模型的数量是订单真实的数量。

**姿态优先，但供应商额度是共享的。** 复核与姿态默认使用同一个模型条目，也就是同一个密钥、同一份速率限制与配额；取不到姿态时 `paper` 会停止开新仓。因此以下情况复核让路、在途调用被取消：供应商最近 15 分钟内以限流或配额拒绝过任一类调用；`posture.source: builtin` 时还有姿态提问失败尚未恢复、某策略没有生效姿态、姿态轮次进行中。但**已经被复核用掉的额度无法收回**。要完全隔离，请用 `review.model` 指定一个带独立密钥的 `llm_models` 条目；`paper` 下两者同一条目时启动会告警。

**费用。** 复核有自己的预算与熔断：用尽它不影响姿态提问，反之亦然。预算随 UTC 日逐步开放（零点时 15%），持仓提问至多用其中 60%。每次调用前按其最大可能用量检查上限，一天的用量以上限为界：默认 150 次调用、400,000 token、4 美元（按每百万输入/输出 2.5/10 美元计，400,000 token 全是输出时恰为 4 美元）。美元数按模型条目的 `price_in` 与 `price_out` 计算，并非供应商账单；没有单价时费用未知、只有次数与 token 上限（此时显式写正数的 `usd_per_day` 会在启动时被拒）；`usd_per_day: 0` 表示不限。提供方不返回用量时按预留全额计，每次约 1 万 token，这些 token 约够 40 次。

**模型看到什么**：已收盘 bar 的特征、订单或持仓的参数（比例形式）与账户比例（仅 `share_account_data: true` 时给金额）。不发送订单标签、策略名、账户名与以往的理由。

**怎样看打分。** `/advice/score` 中 `entry_review` 与 `exit_review` 分组带 `if_enforced` 与 `review`，另有 `coverage` 说明问了多少、答了多少、漏了哪些；漏掉的订单可能并非随机。开仓复核只评判成交前到达的回答：否决或缩小按该订单自己的已实现结果推算；成交后到达的回答针对的是另一个选择（立即平仓而不是不开仓），不计分。持仓复核看**那时离场是否比实际离场更好**：比较回答到达时的价格与实际平均平仓价，不含手续费和滑点，与订单本身盈亏无关。按触发原因分开（`review.triggers`）：`cadence` 是定时提问，`adverse` 只在持仓浮亏时提问，两者从不合并。收紧止损只计数，不进任何比率，因为不模拟价格走到它会怎样。样本少于 30 只显示计数。

:::caution
这些数字是假设值：描述过去的模拟订单，没有包含换一个决定之后会发生什么，**不能作为复核能改善收益的证据**。
:::

回测从不提问。只有 `review.apply: true` 时回测才按录制执行复核；否则录制中的复核只在 `advice.json` 里计为 `reviews_ignored`。

### 让复核改动模拟盘订单 {#review_apply}

`review.apply: true` 让复核结果作用于模拟盘订单。默认关闭；真实账户和交易所测试网（`env: prod` / `test`）带此项时**拒绝启动**，无论 `mode` 是什么。

**复核能做什么**，全部只朝降低风险的方向：

| 订单 | 回答 | 效果 |
| --- | --- | --- |
| 被复核的开仓 | 否决 | 撤销；若此时已成交则平掉 |
| 被复核的开仓 | 缩小 | 砍掉相应比例（挂单或已成交）；从不超过策略要求的数量 |
| 被复核的开仓 | 收紧止损 | 把它的止损移得更近 |
| 持仓 | 收紧、减仓、平仓 | 止损移近、平掉相应比例，或全部平掉 |

**做不到的事**：开仓或加仓、放宽或取消止损、改杠杆、品种或方向、动被复核订单以外的任何订单。新止损必须比现行止损更近、位于价格的亏损一侧（挂单开仓还须在其限价的亏损一侧），且至少留出最小间距，避免变相立即平仓。

**何时生效。** 回答从不阻塞 K 线处理。它在回答到达之后收盘的下一根策略 K 线上、策略自身回调之后生效。到那时已超过 3 根 K 线的回答（例如数据中断之后）记为过期，不执行。**策略优先**：策略在该 bar 上平该订单，或订单已在平仓，回答即丢弃。每个订单每根 bar 至多一个回答生效，每个回答只用一次。迟到的回答只在当时仍然降低风险时才生效：开仓已成交则否决变为平仓；不再更紧、或设置时价格已触及或几乎触及的止损被跳过；已结束的订单不动。提问失败、超时或回答不合规时，订单完全按策略原样进行。

**复核设的止损会保持。** 复核设的止损生效期间，策略若要放宽它（更远的价格、取消止损或更小的平仓比例），止损保持复核的值；策略仍可继续收紧。每个订单第一次发生时记录一次（`held`）。订单结束、或只平一部分的止损已触发后，保持随之结束。

**止损要确认。** 只有订单系统确实持有新止损后才记 `stop_moved`，无法确认时记 `refused`。模拟盘中确认可能让执行它的那根 K 线稍有延迟（订单系统繁忙时最多几秒）。

**模型出错时的边界。** 会让订单剩余部分低于市场最小下单量、或低于订单 1% 的缩减，直接平掉整单。

| 配置（`ai_advice.review`） | 默认 | 作用 |
| --- | --- | --- |
| `veto_cooldown` | `15m` | 复核否决或平掉订单后，同一策略、品种、方向的新开仓在此时长内被拒绝（`advice_cooldown`）；`0s` 关闭 |
| `max_actions_per_position` | `3` | 复核对单个订单最多执行的动作数 |
| `max_actions_per_day` | `20` | 每个策略每个 UTC 日最多执行的复核动作数，从机器人启动起计 |

错误或恶意的模型最坏能做到的是：在上述上限内提前平掉它被问到的每个持仓，付出手续费并错过该笔交易本可获得的结果。它不能加大任何持仓、开仓或放宽止损，所以风险敞口只会不变或减小。

**单个策略可以退出**，其他策略照常生效：在它的 `run_policy` 条目上设 `no_review_apply: true`。它的复核仍然记录。

**在模拟盘中试用。**

1. 先用 `mode: shadow` 加 `review.apply: true`。每个动作都计算并记录，但订单不变，复核打分仍评判它本会带来什么。
2. 改为 `mode: paper`。动作会改动模拟盘订单；由此产生的平仓标签为 `ai_review`。
3. 在看板的 **AI 决策** 页查看：已执行的动作（否决入场、缩小入场、收紧止损、减仓、平仓）以及未改动订单的回答（按原因）。`/advice/status` 的 `review.applied` 与 `review.dropped` 是启动以来的同样数字。

**怎样看结果。** 改动了订单的复核在 `/advice/score` 的 `review.applied` 中计数，**不打分**：模拟盘无法知道订单原本会怎样。被否决的开仓从未成交，被平掉的持仓没有走完，之后的开仓又取决于两者。同一订单的其他复核也不计入（`review.altered`）。要做比较，请把同一份录制在回测中回放两次（`review.apply` 分别为 true 和 false），对比两份报告。这说明录制的回答在录制的 K 线上改变了什么，并不说明模型好不好。

**回放。** `mode: replay` 且 `review.apply: true` 的回测按相同规则在相同的 bar 上执行录制的回答。开仓复核按策略、品种、bar、标签和方向查找；持仓复核按同方向、同标签、同入场 bar 的持仓查找（有多个时取次序相同的那个，每个回答对应各自的订单）。模拟盘因速率或预算上限而没有提问的开仓会记录下来，回放中计为 `not_asked`，不算缺失。与模拟盘不同的运行（数据、成交或策略不同）会反映在 `advice.json` 的 `reviews` 与告警 `ADVICE_REVIEW_DIVERGED` 中。

## AI 提议开仓 {#propose}

`ai_advice.propose` 让**明确为此编写的策略**向模型要一笔开仓。它**默认关闭**，只用于模拟盘和回测回放；`env: prod` / `test` 一律拒绝启动。它是实验功能，不代表能提高收益。

模型只决定三件事：方向（做多、做空或不开）、策略给定最大规模的几成、止损价。品种、杠杆、数量上限、订单类型都由代码决定；止损必须在亏损一侧且距离在策略给定的区间内。没有回答、超时、回答违反任一规则，结果都是**不开仓**。

```go
return &strat.TradeStrat{
	Spec: strat.Spec{WarmupNum: 100},
	Handlers: strat.Handlers{
		OnBar: func(s *strat.StratJob) {
			if s.Orders().Count(strat.Both) == 0 {
				s.Propose(strat.ProposeSpec{Tag: "ai", SizeRate: 0.5, MinStopDist: 0.005, MaxStopDist: 0.05,
					Facts: map[string]float64{"trend": 1}})
			}
		},
		OnProposal: func(s *strat.StratJob, p *strat.Proposal) {
			if p.Action() != "none" {
				_ = s.EnterProposal(p)
			}
		},
	},
}
```

- `Propose` 只能在主 K 线回调中调用，且需要 48 根已收盘的 bar；已有订单或已有未答复的问题时返回 `false` 与原因。
- 回答在**下一根 bar** 开始前经 `OnProposal` 交付。
- `EnterProposal` 下一张当前收盘价的限价单，只挂一根 bar。规模为策略通常的开仓金额 × `SizeRate` × 模型比例，不会超过一笔普通开仓。价格已走到止损不再合规时拒绝（`stale_price`）。
- 只需要平仓规则时照常用策略自己的止盈和平仓；`ProposalTakeProfit` 可附加止盈价。
- 配置了姿态来源时，姿态同样约束提议开仓；只用提议时可设 `posture.source: off`。
- AI 提议的开仓**不会**再交给逐单复核（`review`）。

### 在模拟盘中试用 {#propose_paper}

内置示例 `examples:ai_entry` 已按上面的方式编写：空仓时提问（止损距离 0.5%～3%，规模最多为普通开仓的一半），拿到回答后挂一根 bar 的限价单，持有 `hold`（默认 12）根 bar 后平仓。在[模拟盘配置](#paper)上改两处即可：把 `run_policy` 的策略换成 `{name: 'examples:ai_entry', engine: time_series, run_timeframes: [15m]}`，并把 `ai_advice` 换成下面这段（`propose.budget` 是每日上限）：

```yaml
ai_advice:
  mode: shadow                     # 只记录提议；确认无误后改为 paper 才会开仓
  posture:
    source: off                    # 只用提议；保留 builtin 时姿态同样约束提议开仓
  propose:
    enabled: true
    model: advisor                 # 省略沿用 ai_advice.model
    deadline: 20s                  # 5s～60s，且不超过下一次收盘
    calls_per_run: 200             # 本次运行最多向模型提问次数，0 不限
    # usd_per_run: 1               # 本次运行费用上限，需配置 price_in / price_out
    budget:                        # 提议自己的每日上限（默认值）
      calls_per_day: 100
      tokens_per_day: 200000
```

模型能影响的只有**方向、比例（至多策略给定规模）和止损价**；品种、杠杆、订单类型、有效期、平仓规则都不受它影响。提问只包含价格比例、成交量相对值、策略的 `Facts` 与账户比例；`share_account_data: true` 才发送金额。仅 `ai_advice` 覆盖的策略、且仅默认账户可以提问（其他账户返回 `not_covered`）。

提问从不阻塞 K 线处理：答案最迟在下一根 bar 使用。没有按时回答、调用失败、回答不合规、预算用尽或队列已满都只是**不开仓**。提议有自己的每日预算 `propose.budget`，不占用复核的额度。轮到某个问题时剩余时间已不够一次调用，就不发给模型（`no_time`），所以同一根 bar 上提问的任务多于模型来得及回答时，排在后面的任务得不到回答。连续 5 根 bar 的提问都失败（该 bar 没有任何回答）后暂停提问（10 分钟起倍增，最长 2 小时）。`usd_per_run` 按每个问题的最大可能费用预留，因此可能在略低于上限处就停止提问。

看板 **AI 决策** 页的“AI 提议开仓”块和 `/advice/status` 的 `propose` 给出提问、回答、失败、开仓订单数与按原因的未开仓数。常见原因代码：

| 代码 | 含义 |
| --- | --- |
| `model_none` | 模型认为不应开仓 |
| `timeout` | 下一根 bar 前没有回答 |
| `error`、`invalid`、`refused` | 调用失败、回答违反规则、模型拒答 |
| `over_budget` | 每日或本次运行的上限用尽 |
| `queue_full`、`breaker` | 排队已满、连续失败后暂停 |
| `no_time` | 轮到时剩余时间不够一次调用，没有发给模型 |
| `posture_priority` | 姿态提问或供应商限流优先 |
| `bar_expired`、`stale_bar` | K 线或回答来得太晚 |
| `stale_price`、`price_rescaled` | 价格已走出回答允许的范围、价格复权 |
| `shadow` | `shadow` 模式，只记录 |

`decisions` 页可按类型 `entry_proposal` 查看每次提问的冻结输入、模型原文与结果；打分里提议单独成组，只看已平仓订单是否盈利——没有“不问模型”的对照，不能说明模型有用。

### 回放 {#propose_replay}

下载 `/advice/export`，按[回测回放](#replay)配置 `mode: replay`、`propose.enabled: true`（策略、周期、数据与 `Facts` 须与录制时一致）。回放按同样的输入查录制；模拟盘中因太晚或超时而没开仓的提议在录制里标记为过期，回放同样不开仓。

模拟盘的录制只能重放回测也在提问的那些 bar 上的决策。策略是否提问取决于当时的持仓，而模拟盘与回测的成交并不相同：早期的一处差异（例如某笔订单早一根 bar 成交）会改变之后在哪些 bar 上提问，两次运行的开仓从此可能不同。回放模拟盘录制时建议设 `on_miss: block`；默认的 `error` 会在回测第一次在模拟盘没提问的 bar 上提问时失败。

`advice.json` 的 `proposals` 给出命中、账户不同、缺失、不开仓、下单数（`entered` 含从未成交的开仓单，订单历史不保留它们）以及 `unused`：回放时间范围内录下、但回测从未提问的提议数。`unused` 不为 0 时给出警告 `ADVICE_PROPOSAL_UNUSED`：结果并不是录制时的那次运行。

## 在回测中回放 {#replay}

回测不会调用模型。模型在历史时刻的回答无法重现，也可能已经“知道”后来的行情，因此回测只能重放**当时录下的**决策：

1. 准备录制文件（JSONL，由模拟盘的 `/advice/export` 下载），放到数据目录。文件末行是记录数与摘要。文件残缺或损坏、改动后摘要未重算，时间不合理，或回答与其裁决不符，回测都拒绝启动。这不能防伪造：重新计算摘要的人可以写入任何内容，因此只使用来源可靠的录制。
2. 录制中的策略名须与 `run_policy` 的名称一致（同名策略依次为 `name`、`name_2`……），品种写作 `市场标签@品种`，或用 `*` 表示全部品种。
3. 配置并运行回测，区间取在录制范围内：

```yaml
ai_advice:
  mode: replay
  # policies: [my:trend]   # 只约束这些策略；省略为全部
  replay:
    file: $advice/recording.jsonl   # $ 或 @ 表示数据目录
    on_miss: error                  # 或 block
```

4. 再用 `mode: off` 跑一次相同区间，对比两份报告，才能看出 AI 决策带来的差异。

录制范围指某个策略和品种的第一条姿态生效到最后一条到期。失败的提问只有在距其余记录不超过一个姿态有效期时才延长范围：

- **范围内的空档**拒绝开新仓。可能是当时提问失败、姿态过期，也可能是录制程序没有运行或记录缺失，文件本身无法区分。报告把这些开仓计为 `gap`，把策略自己读取姿态落空计为 `view_gaps`，并以 `ADVICE_REPLAY_GAPS` 警告给出两者的占比。
- **范围外**无从得知。`on_miss: error` 使回测失败，并给出录制范围和第一个缺失的时刻；`block` 跳过这些开仓，报告以 `ADVICE_REPLAY_PARTIAL` 警告标出数量。

录制时以 `shadow` 模式得到的姿态在回放中同样生效，因此可以先只记录、再评估它若生效会怎样。`replay` 不能与 `relay_sim_unfinish` 同用。`backtest --separate` 会逐个策略单独回测：`policies` 覆盖到的策略回放录制，其余按没有 AI 建议运行。

`replay.file` 指向的文件不存在时，回测预检与回测本身都会失败，并给出实际查找的路径（`$/` 或 `@/` 表示数据目录）。

## 回放的报告 {#replay_report}

结果目录多出 `advice.json`：

| 字段 | 含义 |
| --- | --- |
| `mode`、`on_miss` | `replay` 与生效的 `on_miss` |
| `file`、`file_hash`、`records`、`models` | 录制文件名、哈希、记录数与作答模型 |
| `recorded_ms`、`covered_ms` | 录制的起止时间；其中任一策略或品种有姿态的时段 |
| `entries` | `hit`（有有效姿态）、`gap`（录制中的空档）、`miss`（范围外）；`passed`、`scaled`、`scaled_refused`（缩小后不足最小下单量而被拒）、`blocked`（含空档与范围外）与 `by_reason` |
| `proposals` | 仅启用[提议](#propose)时：`hit`、`drifted`、`miss`、`none`、`entered` |
| `reviews` | 仅当启用 [`review.apply`](#review_apply)：`hit`、`drifted`（开仓价格不同，或效果与模拟盘记录的不同）、`miss`（没有录制复核的开仓，保持原样）、`applied`、`unused`、`not_asked`（模拟盘因速率或预算没有提问）、`held`（放宽止损被拦下的订单数） |
| `reviews_ignored` | 录制中未被本次运行执行的[复核](#review)记录数 |
| `views`、`view_gaps`、`view_misses`、`first_miss_ms` | 策略读取姿态的次数：全部、落在空档中、在范围外；第一个缺失的时刻，0 为没有 |
| `before_model_cutoff` | `true` 表示回放区间早于模型的知识截止日期，模型可能已知道结果，结论不可信，报告以 `ADVICE_BEFORE_MODEL_CUTOFF` 警告；仅当 `llm_models` 对应条目设置了 `knowledge_cutoff` 时出现 |
| `latency_ms` | 录制时从提问到得到回答的耗时分布 |

回答耗时只作报告，不会加到成交时间上。

回测报告页用 **AI 参与** 块展示该文件及 `ADVICE_*` 警告。要知道这些决定改变了什么，再用 `mode: off` 回测同一区间，并在回测历史中对比两次回测。

## 在策略中读取姿态

```go
if v, ok := s.Facts().Advice(); ok && !v.Active {
	return // 没有有效姿态，新开仓会被拒绝
}
```

`ok` 为 `false` 表示没有 AI 作用于该策略（关闭、`shadow`、`policies` 未覆盖或预热期），照常交易。读取姿态不是必须的：无论策略是否读取，闸门都照常执行。

全部配置项见[配置](./configuration.md)与 `doc/config.yml`。[逐单复核](#review)在 `review` 下设置。
