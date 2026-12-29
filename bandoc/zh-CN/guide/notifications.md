---
title: "消息通知"
---

实盘任务可通过 `rpc_channels` 配置企业微信、Telegram 和邮件，按消息类型及账户过滤。通知由任务自己的会话发送，与对应订单、钱包和语言配置绑定。

## 邮件示例

将下面内容合并到运行配置，替换 SMTP 和收件人信息：

```yaml
name: my-bot
mail:
  enable: true
  host: smtp.example.com
  port: 465
  username: sender@example.com
  password: YOUR_SMTP_PASSWORD
rpc_channels:
  email_notice:
    type: email
    touser: receiver@example.com
    msg_types: [status, exception, entry, exit]
    accounts: []
    min_intv_secs: 5
    retry_delay: 30
webhook:
  status:
    content: '{name}: {status}'
  exception:
    content: '{name}: {status}'
  entry:
    content: '{name} {account} {pair} {strategy} {enter_tag} {price:.5f}'
  exit:
    content: '{name} {account} {pair} {strategy} {exit_tag} {profit:.2f}'
```

`webhook` 是各类消息的**内容模板**，不是通用 HTTP URL 渠道；当前 `rpc_channels.*.type` 支持 `wework`、`mail`/`email` 和 `telegram`。仅配置 `mail` 不会自动创建通知渠道，还需配置 `rpc_channels` 和对应消息模板。

## 筛选与发送

| 字段 | 含义 |
| --- | --- |
| `disable` | 禁用该渠道 |
| `msg_types` | 允许的消息类型，留空允许全部；包括 `status`、`exception`、`startup`、`entry`、`exit`、`market`、`script_notify`、`approval_notify`。每个新的实盘审批请求及其结果都会发送 `approval_notify`，模拟与真实账户相同（见[模拟交易审批](../advanced/mcp.md#模拟交易审批)） |
| `accounts` | 允许的账户名，留空允许全部 |
| `keywords` | 消息关键词筛选 |
| `min_intv_secs` | 最小发送间隔，秒 |
| `retry_delay` | 失败重试间隔，秒 |
| `proxy` | 渠道代理配置 |

消息异步排队，可能合并发送；不能用收到通知的时刻代替交易所成交时间。发送受 `min_intv_secs` 限速，失败后按 `retry_delay` 重试；停止时尚未发出的消息会被丢弃。模板字段随消息类型而变，入场/出场可使用 `pair`、`strategy`、`price`、`value` 等对应字段。

## 按账户绑定渠道

多账户时，可在 `accounts.<账户名>.rpc_channels` 中引用全局渠道并覆盖部分字段，为该账户生成专属渠道：

```yaml
rpc_channels:
  tg_main:
    type: telegram
    token: "BOT_TOKEN"
    chat_id: 123456
accounts:
  acc1:
    rpc_channels:
      - name: tg_main
        msg_types: [entry, exit]
```

- 每项必须含 `name`，且须是全局 `rpc_channels` 中已有的渠道名，否则启动报错；其余字段覆盖该渠道的同名配置。
- 未写 `accounts` 字段时，默认只发送该账户的消息。
- 生成的渠道名为 `<name>_<账户名>`；全局渠道本身仍然保留，不受影响。
- `no_trade: true` 的账户会跳过。
- 未配置全局 `rpc_channels` 时不会创建任何渠道。

## 共享账户（Hub）机器人

在仪表盘「配置」页可以查看当前账户可见的通知类型、账户覆盖及启用状态。账户管理员可点击「发送测试」，向当前账户可见且启用的邮件、企业微信和自建 Telegram Bot 渠道投递固定测试消息，并在列表中查看逐渠道结果。测试独立于消息类型、关键词过滤和异步队列。成功表示服务商或 SMTP 服务器已接受消息。页面只显示脱敏后的失败原因，Telegram 官方中转会显示跳过，因为它无法确认平台已接收消息。

在默认的 prod/dry-run 共享账户路径上，机器人的每个账户都有自己的通知会话。Telegram 渠道（`type: telegram`，包括账户对它的引用）只为第一个可交易账户启动（账户名最小者，排除 `no_trade` 账户；只有一个账户时即该账户），因为一个 bot token 在一个进程内只允许一个命令监听；其他账户跳过并记告警（它们的消息不经 Telegram 发出）。这个监听服务进程内的全部账户：`/account` 列出它们，`/switch <账户名>` 选择操作对象，命令由所选账户自己的运行时执行；有多个账户且尚未选择时，改变交易的命令（`/close`、`/close_all`、`/disable`、`/enable`、`/script_off`）会被拒绝并提示先选择账户，只读命令总是显示所对应的账户。企业微信和邮件渠道对每个账户都有效。消息异步发送：经容量 256 的有界队列，队列满时丢弃并告警。启动时发送状态消息，关停时发送 `bot stop` 消息并最多等待 3 秒，仍在队列中的消息会被丢弃。异常告警走同一队列。

手动开单（仪表盘或 `force_enter`）最多等待 5 秒结果；之后交易所或账户才拒绝的，订单页会显示该订单未成交，打开着订单页或概览页的仪表盘会弹出提示，同时发送一条 `exception` 通知（`status: manual_entry_rejected`，含品种、策略、订单号和原因码）。需要收到它，通知渠道的 `msg_types` 要包含 `exception`（或留空）。

## 信号推送

`signal_push` 把实盘订单每个成交腿（入场、出场、部分平仓）推送到 bansite 信号，供跟单者复制。仅真实实盘（`env: prod/test`）生效；dry-run 和回测不推送。

```yml
signal_push:
  enable: true
  addr: www.banbot.site:6788   # 可省略
  secret: "<bansite 信号密钥>"
  accounts: []                 # 空表示全部账户
  strategies: []               # 空表示全部策略
  max_delay_secs: 0            # 默认最大跟单延迟，0 表示用 bansite 信号默认值
```

- 密钥不会写入日志，配置展示时会被屏蔽。
- `max_delay_secs` 优先级：`strat.Info("max_delay_secs", …)`（单个信号）> `Spec.SignalMaxDelaySecs`（策略）> `signal_push.max_delay_secs` > 0。
- 保证金模式：策略可在 `strat.Info("margin_mode", ...)` 声明 `cross` 或 `isolated`，随信号的 `margin_mode` 字段推送，bansite 上选择“跟随带单者”的跟单者据此设置保证金模式。订单本身不记录保证金模式（沿用交易所账户设置），未声明或取值无效时推送空串，跟单者不会设置。
- 消息进入容量 1024 的队列（满则丢最旧），由后台独立连接发送；发送失败按退避重试，重连后重发。每个腿有稳定的 `local_id`（`<订单标识>#enter`、`<订单标识>#exit#<出场时间>`，订单标识含品种、sid、策略、方向、入场标签与入场时间），重发是幂等的。重启后会重发未平仓订单的入场腿。
- 只推送完全成交的腿，不推送入场的部分成交。

### 消息格式 {#signal_format}

每条消息是一个 JSON 对象（`signal_version` 为 4）。字段只追加不改名：第一组是版本 1 的字段，其后是版本 2 追加的品种身份字段和版本 3 追加的腿意图字段。

| 字段 | 含义 |
| --- | --- |
| `secret`、`local_id`、`order_id`、`entry_local_id` | 密钥、腿的稳定 id、交易所订单号、出场腿对应的入场腿 id |
| `symbol` | 品种的规范代码（目录里的 `Instrument.Symbol`，如 `BTC/USDT:USDT`、`600000.SH`）。它只在同一 `scope` 内唯一：多市场下同一代码可以是不同品种，接收方必须用 `sid` 或 `(scope, symbol)` 识别品种，不能只用 `symbol` |
| `timeframe`、`side`、`is_short`、`leverage`、`margin_mode`、`strategy`、`tag`、`max_delay_secs` | 周期、该腿方向（buy/sell）、是否做空、杠杆、保证金模式、策略、标签、最大跟单延迟 |
| `price`、`amount`、`filled`、`average`、`cost`、`fee`、`fee_asset`、`status`、`traded_at` | 价格、数量、成交量、均价、成本（`filled*average`）、手续费与币种、状态、成交时间（毫秒） |
| `sid` | 品种稳定 id，必有 |
| `market` | 服务该品种的运行时市场标签；没有市场服务时为空串 |
| `venue` | 该市场的交易场所 id；市场无经纪账户时为空串 |
| `asset`、`kind`、`scope` | 资产类别（`crypto`/`stock`/`etf`/`index`/`future`/`forex`/`cfd`/`bond`）、品种类型（`spot`/`perp`/`future`/`option`）、归属范围（上市 MIC 或场所 id） |
| `base`、`quote`、`multiplier` | 基础货币、计价货币、一个数量单位的价值（版本 4 起线性加密合约恒为 1；之前为场所合约面值） |
| `signal_version` | 消息版本，当前为 4；没有此字段的消息是版本 1 |
| `is_exit`、`position_side` | 引擎在创建该腿时确定的角色（版本 3）：`is_exit` 为 true 表示出场腿（平仓或减仓），入场腿为 false；交易所的 reduce-only 下单标志不是字段（引擎不记录各腿是否带该标志，现货没有该标志，出场腿本身必然只减仓）；`position_side` 为 `long` 或 `short`，是该腿所属持仓的方向（对冲模式即交易所持仓方向，单向和现货即订单方向）。现货卖出已持有的多头、单向模式下买入平空、对冲模式下任一方向的平仓腿都是 `is_exit`，接收方不必再用 `entry_local_id` 推断；版本 1、2 的消息没有这两个字段，可退回用 `entry_local_id` 是否非空判断 |

品种目录不认识该 `sid` 时，`market`、`venue`、`asset`、`kind`、`scope`、`base`、`quote` 为空，`multiplier` 为 0，`sid` 与 `signal_version` 仍有值。

## 脚本通知（script_notify）

信号脚本（`slot: signal`）调用 `ctx.notify` 时发送类型为 `script_notify` 的消息，内容带脚本名、版本、哈希前 8 位、品种、周期与级别。未配置 `webhook.script_notify` 时使用内置模板；渠道设置了 `msg_types` 白名单时需加入 `script_notify`。同一脚本、同一品种默认 60 秒内只发一条，被抑制的条数附在下一条消息末尾。启用含交易能力的脚本需要确认时，也会发一条同类型预览消息，提示到 Web 或 MCP 确认。

Telegram 增加 `/scripts`（列出当前账户已启用脚本与最近运行状态）和 `/script_off <id>`（停用）。Telegram 不能启用脚本，也不能批准交易能力。

## 企业微信与 Telegram

企业微信使用 `type: wework`，填写 `corp_id`、`agent_id`、`corp_secret`、`touser`。Telegram 自建机器人使用 `type: telegram`，填写 `token`、`chat_id` 等字段；全部配置形式见配置模板。

Telegram 除通知外还有 `/orders`、`/close`、`/status`、`/disable`、`/enable`、`/unfreeze`（复核账户后解除风控冻结，见[共享账户与 Hub](./execution.md)）等远程命令，可能影响交易。它的身份授权依赖所选 Telegram 通道，不等同于 Dashboard 的 `api_server.users` 账户角色；部署前确认通道访问范围。

通知配置变更通常需要重启。先使用可控的测试账户核查发送结果和日志。更多字段见[配置](./configuration.md)，编程接口见 notify/channel API。
