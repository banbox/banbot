---
title: "共享账户与 Hub"
---

时序、因子及混合策略的默认实时入口通过本机 Hub 使用同一个账户执行服务。机器人负责行情输入、策略计算和订单展示；Hub 负责账户账本、私有报告、净额下单和挂单/保护推进。停止机器人不等于平仓，也不等于停止 Hub 中的账户。

## 选择运行方式

| 目标 | 配置和命令 | 账户位置 |
| --- | --- | --- |
| 历史回测 | `backtest`，因子选 weights/events，混合选 events | 进程内模拟账户 |
| 因子/混合历史 paper 回放 | `trade --dry-run` | 历史 events 回放，不连接实时 Hub 账户 |
| 实时模拟 | `env: dry_run`；`trade` 在进程内承载 Hub，设了 `hub_socket` 则连接 `bot hub` | Hub 持久化 paper 账户 |
| 生产交易 | `env: prod`；`trade` 在进程内承载 Hub，设了 `hub_socket` 则连接 `bot hub` | Hub 持久化账户，须验证真实会话能力 |

`execution.live_provider` 省略、`hub`、`banexg` 均选择 Hub。Hub 无法启动（设了 `hub_socket` 时为未运行）即启动失败，不回退本地发送。自定义注册 provider 只适用于显式生产嵌入，同一机器人不能与 Hub 混用。不存在绕过账户执行服务的本地发送入口。

### 内嵌生产时序账户恒用 Hub 订单管理器

内嵌生产时序机器人（`env: prod` 且 `execution.live_provider` 为注册的自定义内嵌名，非省略、非 `banexg`/`hub`；含混合机器人中的时序账户）恒使用与默认 Hub 机器人相同的 Hub 订单管理器，Hub 是机器人进程内的：直接包住机器人自己的共享账户，不启动 socket 或行情流，也不关闭该账户。没有门面选择项（只有一种时序订单管理器 `TSOrderMgr`：实盘与 dry_run 用 journal committer，混合回放用同步 committer；同账户混合因子+时序机器人的时序部分也是，其因子部分仍直接使用同一账户，报价复用不会给因子执行早于其可执行时间的报价；默认 socket Hub 下的混合账户，时序部分同样经 Hub 机器人桥）。

- `execution.ts_facade` 不是配置键，在 `execution` 或 `accounts.<账户名>` 下出现（任何取值）都会在加载配置时报错，须删除该键。
- 升级：原先以旧共享门面运行的账户，在首次启动时（机器人 journal 尚不存在且账户存在活动的旧订单：持仓、止损、阶梯止盈、OCO、挂单入场）自动一次性导入旧检查点；旧数据保持不动。若某个订单无法忠实映射，整个导入被拒绝并带原因启动失败，不写入任何内容。
- `take_over_strat`（外部持仓接管）受支持。
- 机器人 journal 为 `<数据目录>/execution/robots/ts-local-<hash>.json`，与 socket Hub 机器人的 journal 相互独立。
- 进程内 Hub 每秒推进一次挂单（入场与保护），失败只记警告日志；账户冻结仍由账户自身的报告循环按原规则处理。

要让账户以 stock banexg 能力走内嵌路径，用自定义名注册 `entry.NewBanexgLiveBinding`（`entry.RegisterFactorLiveBinding("<名称>", entry.NewBanexgLiveBinding)`），并设置 `execution.live_provider: <名称>`。内嵌模式拒绝已声明的 `leverage`（请在交易所侧设置）；相对路径的 `execution.store` 相对于声明它的配置文件所在目录解析。内嵌入口对同一品种的报价复用 1 秒（并发读取共用一次请求，失败不缓存）；资金费由账户私有报告 worker 恢复（现金不符时，以及至多每 5 分钟一次），入口自身不轮询。因子 funding 数据源按账户整体每分钟轮询一次，遇到瞬时交易所错误会重试。

## 配置与启动

1. 准备市场/数据库基础配置和已编译策略。默认 Hub 接受 `prod`/`test`/`dry_run` 账户；每个账户交易一个场所会话并以一种币种结算。现货、股票、线性与反向合约按品种注册；单腿期权与债券受支持（见[期权与债券](./options_bonds.md)）；多腿期权、反向期权与实物交割期货被拒绝。
2. 在机器人配置中声明稳定策略 `id`、`account` 和同账户策略的 `capital_weight`，配置正的 `wallet_amounts`。纯时序机器人不必再写 `execution` 声明：引擎从普通配置推导每个账户的有效声明（见下节“最小配置”），显式写的键覆盖推导值。资本分配不是向交易所充值，也不能超过可分配账户资金。
3. 需要精确控制品种单位时才配置 `execution.instruments`（可省略，由 `pairs` 推导），以 SID 为键，逐项提供 `id`、`version`、`valuation`（`spot`、`linear_perpetual`、`linear_future`、`inverse_perpetual`、`inverse_future`）、`settlement_currency`、`quantity_step`、`price_tick`、`contract_size`、`money_scale`，以及最小下单量 `min_steps`（以 `quantity_step` 为单位的步数）和最小名义额 `min_notional`。纯时序的 instrument ID 为标准 symbol；因子的 SIDMap 必须与 instrument 对应。单位、版本和精度须与 banexg 标准市场元数据一致，不要复制其他品种的数值。注册时会与公开市场元数据比对：单位和精度须一致，`min_steps`、`min_notional` 不得低于交易所要求，否则拒绝启动。
4. 在主机和所有可能发送同一物理账户的进程中使用相同的发送租约目录。Hub 缺省为 `<数据目录>/execution/sender-leases`（租约按账户键在目录内区分，同目录共享是正确的）；显式配置 `execution.sender_lease_dir` 时必须是各进程相同的绝对路径，不同目录的锁不能防止重复发送。切换前先停止并迁移旧发送方，不可并行启动新 owner。
5. 生产机器人提供账户凭据及 `funding_policy: required-stream`，并通过能力与启动对账检查。实时模拟提供正模拟现金，持有永续时使用 `funding_policy: venue-rate`（缺省，真实资金费率）或显式 `explicit-zero`；不接受以 `required-stream` 替代。

6. 生产账户的持仓模式必须符合其 `position_mode` 设置（默认 `oneway`，也可为 `hedge` 或 `auto`，见实盘交易指南），且 API Key 须允许交易。Hub 在注册生产账户时、任何下单路径建立之前检查：不允许交易、余额或权限拉取失败、持仓模式不满足策略时拒绝注册（类型化问题 `position_mode_mismatch`、`position_mode_unsupported`、`position_mode_unknown`）；Key 允许提币、Key 没有 IP 限制、场所不报告交易权限（`trade_permission_unknown`）只记告警。dry_run 账户没有凭据，不做检查。内嵌凭据的机器人（不经 Hub）启动时执行同一检查，失败则拒绝启动。

### 最小配置：由引擎推导执行声明

纯时序机器人（策略、市场、`pairs`、`wallet_amounts`、`leverage`、账户凭据）无需手写 `execution`。`bot trade` 与 `bot tool validate-config --for live` 用同一个函数计算每个交易账户的有效声明；`validate-config --json` 的 `execution[]` 给出结果与每个值的来源（`config` 或 `derived`），不含凭据。

```yaml
env: dry_run
markets:
  crypto: {venue: binance, type: linear}
pairs: ['BTC/USDT:USDT', 'ETH/USDT:USDT']
wallet_amounts: {USDT: 1000}
leverage: 3
run_policy:
  - {name: my_strategy, run_timeframes: [1m]}
accounts:
  default: {}
```

推导规则（显式写的 `execution.*` / `accounts.<名>.*` 键总是优先）：

| 项 | 推导 |
|---|---|
| 品种 | 只取该账户场所会话（`BindAccount`：`accounts.<名>.venue` 与 `market_type`）的市场里的品种，别的场所的品种不是它的。名字取自该账户时序策略：策略自己的 `pairs`；策略没写 `pairs` 也没写 `universe` 时取根级 `pairs`。`标签@名称` 只属于该市场；不带标签的名字归属会话里**可能**持有它的市场，按市场的 `type`、`kind`、`quote`、`settle`、`asset`（缺省为 profile 的资产类别）与名字的形态静态判断（`BTC/USDT`、`BTC/USDT:USDT`、`AAPL.US`；`BTC` 这类简写不被排除），策略的 `markets` 再限定范围；会话里没有任何市场能持有的名字不属于该账户（需要强行指定时写 `标签@名称`）。最后与显式 `execution.instruments` 合并（来源 `config`、`derived` 或 `config+derived`）：根级 `execution.instruments` 是所有账户共用的清单，每个账户只保留属于自己会话的项，`accounts.<名>.instruments` 原样采用。没有任何品种报 `execution_instruments_empty`。实盘启动取同一份品种，并且每个品种仍向场所核实，场所不列出的被拒绝（只拒这一个品种） |
| 结算币种 | 该账户品种的结算币：品种名里的结算部分（无则计价部分）；名字不带币种（股票代码、简写）时取能持有它的市场的唯一 `settle`（否则唯一 `quote`，反向合约市场除外）；仍没有则为 `base_currency`。多个币种时用 `base_currency`，否则报 `execution_settlement_ambiguous`。两个场所的币种不同，两个账户各有各的结算币 |
| 资本 | `accounts.<名>.wallet_amounts[结算币种]`，没写则取根级 `wallet_amounts[结算币种]`；必须为正，否则 `execution_capital_missing`（`field` 指出该写哪一处）。含义见下节 |
| `margin_rate` | `1 / L`（向上取 8 位），`L` 为账户或根级 `leverage`，未设为 1；全额支付账户（场所会话为 `spot`）的 `L` 恒为 1，根级 `leverage` 对它不适用（`execution[].sources.leverage` 为 `not_applicable`），它自己写的（`accounts.<名>.*`；根级 `execution` 是各账户共用的，不报错但会被收紧：`margin_rate` 取 1、总额与保证金上限不超过资本，`execution[].sources` 中对应键为 `clamped`）`leverage` 大于 1、`margin_rate` 小于 1 或总额上限大于资本报 `execution_leverage_unsupported`；显式值须在 (0, 1]，并满足 `margin_rate × L ≥ 1`（与 Hub 的检查一致） |
| `max_account_margin` | 资本 |
| `max_virtual_gross`、`strategy_gross_limit` | 资本 × `L` |
| `funding_policy` | 无永续：`explicit-zero`；`dry_run` 有永续：`venue-rate`；`prod`/`test` 有永续：`required-stream`（由启动时的资金费校验兑现，不会静默为零） |
| `store` | `<数据目录>/execution/ledgers/<env>/<场所>-<类型>/<账户>/ledger.db`（只用于内嵌拓扑；两个账户指向同一文件报 `execution_store_duplicate`） |
| `sender_lease_dir` | `<数据目录>/execution/sender-leases` |

### `wallet_amounts` 的含义（`prod` / `test`）

`wallet_amounts[结算币种]` 是**分配给这个账户上机器人的额度**，不是账户余额，也不从交易所读取。它决定：

- 策略本金 = 资本 × `capital_weight`（只有一个策略且未设置时为全部资本）。同账户有多个时序策略时资本在它们之间划分：设置了 `capital_weight` 的策略取其份额，未设置的平分剩余部分（都未设置则平分全部资本），合计超过 1（或有未设置的策略而权重已占满 1）时配置即被拒绝（`capital_weight_sum`），权重为 0 或不在 0..1 时同样拒绝（`capital_weight_invalid`）；未设置权重的策略其 `stake_pct` 仍相对账户资本，放大后超过该策略全部本金时按本金封顶，单笔即小于 `stake_pct`；回测中这些策略共用同一钱包，盈亏复利口径因此与实盘不同。需要固定分配时给每个策略写 `capital_weight`）；多策略时省略 `engine` 的 `capital_weight` 同样生效。已按“每个策略都是全部资本”登记过的多策略账户，在未设置权重且账户资本不变时保持原本金；`stake_amount` / `stake_pct` 的单笔金额相对策略本金（`StakeNAVFraction`），盈亏百分比以它为基数。
- 风控上限的默认值：`max_account_margin` = 资本，`max_virtual_gross` = `strategy_gross_limit` = 资本 × 杠杆；账户保证金的上限是 `min(max_account_margin, 账户权益)`。
- `dry_run`：模拟账户的现金就是这个金额，不涉及交易所余额。

交易所的真实余额在账户账本首次建立时一次性导入：账户现金 = 真实结算币余额（含超出资本的部分），各策略本金 = 声明的份额，余下是未分配现金，机器人不动用。之后账本现金随成交、费用、资金费变化，与交易所对账不留容差，不符时冻结账户；声明的金额不再改写账本。策略看到的钱包和权益是账本（真实现金加持仓盯市），不是 `wallet_amounts`。

**用其他币种支付手续费**（如 Binance 的 BNB 抵扣）：账本按成交时刻的价格把手续费折算成结算币，计入策略与订单的盈亏；结算币现金实际没有被扣，这部分记入未分配现金，对账不会因此冻结账户。BNB 等手续费币的持仓与耗用不在账本内。暂时取不到价格时账户保持未就绪并自动重试（不按 0 记，也不冻结）。现货订单若从买到的标的里扣手续费（未开启抵扣的现货买入）暂不支持。

真实余额与声明不一致时：

| 情况 | 结果 |
|---|---|
| 余额少于资本（账本首次建立） | 启动被拒：`execution: declared account capital exceeds actual settled cash: declared <资本>, settled cash <余额>: fund the account or lower wallet_amounts`（命令行错误码 `low_funds`，`detail` 为 `capital_exceeds_balance`；`tool check-account` 事先以 `capital_exceeds_balance` 问题报告同一情况）（策略本金之和超出余额时，同一错误后接 `the strategies declare <合计>, settled cash <余额>`）。不会按余额缩小下单量，也不会“照声明下单、被交易所拒绝” |
| 余额少于资本的 1/3 | 每次启动的账户检查与 `tool check-account` 报 `Balance below 1/3 of wallet_amounts`（只比较该账户自己的结算币种和资本） |
| 余额大于资本 | 接受：这是大账户的子额度。多出的现金保持未分配，下单量只由策略本金决定，保证金不会超过 `max_account_margin`；同一交易所账户上别的程序用掉的部分机器人不知道，同一物理账户只应有一个写入者，多个机器人共用一个账户请用 Hub |
| 运行中余额因亏损低于资本 | 照常运行；保证金受 `min(max_account_margin, 账户权益)` 约束，账本与交易所现金不符时冻结 |

账本建立后可以改资本：下次启动时引擎把配置与已登记声明比较并按规则应用或拒绝（见下一节「修改已运行的机器人」）。首次建账失败（例如余额不足）不会留下任何登记，降低资本后直接重启即可。

**多个账户的资本。**根级 `wallet_amounts` 是机器人的一份预算，**不会在账户之间拆分**。币种不同的账户各取自己结算币种的金额（`{USDT: 5000, USD: 20000}`：加密货币账户用 5000 USDT，美股账户用 20000 USD）。两个账户结算币种相同（例如同一场所的现货账户和合约账户）时，两个账户都读到同一个金额会使风险预算翻倍：`prod`/`test` 报 `execution_capital_shared`，要求每个账户写 `accounts.<名>.wallet_amounts: {USDT: 3000}`；`dry_run` 的纸面账户各有各的账本，不涉及真实资金，每个账户都以该金额起步。

推导值与显式值一样是账户登记声明的一部分：改 `wallet_amounts`、`leverage` 或增加品种按下一节的规则在下次启动时处理。

**单独运行的时序策略不需要外部 Hub。** 缺省 `live_provider`（空、`banexg`、`hub`）且未设 `execution.hub_socket` 时，`bot trade` 在自己的进程内承载 Hub，与 `bot hub` 走同一份代码（`serveHub`）：同样的注册与基线校验、同样的日志与账本（在 `<数据目录>/execution/<账户键哈希>/`）、同样的发送租约（`<数据目录>/execution/sender-leases`）、`dry_run` 同样的模拟撮合与行情流、`prod`/`test` 同样的场所发送器。机器人经临时 0700 目录里的私有 unix socket 和绑定在临时端口的回环行情服务连接它（`spider_addr` 设为非默认值时使用它）。这不是自定义 `live_provider` 路径。承载方先于机器人启动、后于机器人停止（SIGINT/SIGTERM 同时结束二者）。同一账户的第二个进程被发送租约拒绝（`ErrLeaseHeld`），Hub 拒绝的注册（基线不一致）计入启动错误。`validate-config --for live` 输出 `hub: in_process`。

设了 `execution.hub_socket` 则改为连接独立运行的 `bot hub`（`hub: external`），账本与租约都在那个 Hub 里，机器人侧的 `store`、`sender_lease_dir` 不起作用。因子和混合运行始终需要外部 Hub。只有注册自定义 `live_provider` 的 prod/test 才在机器人进程内不经 Hub 建立账户。

进程内承载的限制：账户只归该进程所有（同一账户上的另一个机器人必须使用外部 Hub），随机器人一起停止；恢复登记 `<数据目录>/execution/accounts.json` 由同一数据目录的所有进程共用：每次更新是在独占文件锁（`accounts.json.lock`）下读取、合并、原子改名写回，同一台机器上的多个 bot 不会互相丢失记录（它驱动启动时“账户需要重新认证”的警告）。`<数据目录>/execution/` 下的其余内容都按账户划分（账户键哈希命名的账本目录及其只创建一次的主机声明、发送租约、机器人日志），不同账户的进程互不共享；固定的 `spider_addr` 同一主机只能由一个进程承载。过去未写 `hub_socket`、靠默认 socket 连到 `bot hub` 的机器人，现在会承载自己的 Hub，在该 Hub 持有账户时以租约错误失败：要继续用它请写 `execution.hub_socket`。

**多个机器人共用一个 Hub。**（指外部 Hub。）账户的宿主声明还记录 `position_mode` 与 `paper_funding`：与首次注册不同的机器人以基线不一致被拒绝（没有这两项的旧声明按 `oneway` 与 `venue-rate` 处理）。 Hub 账户的身份是（场所/类型/环境、账户名、结算币种）。两个机器人这三项都相同，就注册同一个 Hub 账户，后者作为附加机器人：要求不可变基线（`margin_rate`、风险上限、模拟现金）完全一致、品种是首个注册的子集、策略 ID 不同（或预算完全一致）。要相互隔离，给每个机器人一个不同的 `accounts.<名>`（`default`、`user` 只是普通名字，没有特殊含义，也不会互相冲突）或不同的策略 ID。受管模拟盘（开发端部署）与 `bot trade` 的 `dry_run` 走同一 Hub 路径，但受管模拟盘只复制运维基础配置写出的执行键（都不是必需的：声明与普通机器人一样推导，每个模拟账户交易其市场类型的品种，未写 `hub_socket` 时机器人在进程内承载 Hub），每个下单场所一个无凭据账户。

以下仅是已有完整配置的路径覆盖片段，不含策略、instrument 或风险声明：

```yaml
env: dry_run
execution:
  live_provider: hub
  hub_socket: /ban/data/execution/hub.sock
  sender_lease_dir: /ban/sender-leases
  store: /ban/data/execution-declaration.sqlite
  funding_policy: explicit-zero
```

`hub` 和 `trade`（不带 `--dry-run`）实盘启动不要求 `time_start`（回放要求）；Hub 实际账户数据库由主机在 `<datadir>/execution` 下按账户身份选择，机器人不能用 `store` 重定向远端账本。账户覆盖直接写在 `accounts.<账户名>`，例如 `accounts.default.hub_socket`，不要新建嵌套 execution 块。

Hub 配置提供数据库、公共市场及发送租约。账户凭据来自机器人的私有注册请求，Hub 不从自己的 YAML 初始化私有账户，也不把凭据传给公共行情采集器。任意 exchange SDK options 不会继承，依赖其中自定义端点/代理时须单独核查。

使用外部 Hub（设了 `hub_socket`）时，先在前台检查启动日志，确认 Hub 监听成功后启动机器人：

```sh
/ban/bot hub --datadir /ban/data --config /ban/hub.yml
# 在另一个终端启动机器人
/ban/bot trade --datadir /ban/data --config /ban/live.yml
```

`spider` 是 `hub` 的 CLI 别名，不需要另起同路径的第二个服务。公共行情地址由 `spider_addr` 指定，默认 `127.0.0.1:6789`；私有 socket 默认 `<datadir>/execution/hub.sock`。改私有路径时，Hub 使用 `--execution-socket /绝对路径`，机器人使用相同 `execution.hub_socket`。Hub 只认命令行参数，不读 YAML 里的 `execution.hub_socket`（那是机器人侧设置）；省略参数时回退到 `<datadir>/execution/hub.sock`，数据目录较长时该路径可能超出 Unix socket 路径上限，生产部署请显式传 `--execution-socket`。

私有 socket 是 Unix domain socket，路径长度受系统限制（macOS 约 104 字节，Linux 约 108 字节）；数据目录路径较长时，请把 `execution.hub_socket` / `--execution-socket` 设为较短的绝对路径（如 `/ban/hub.sock`）。socket 权限为 0600，目录不能对组/其他用户可写；同一操作系统用户下的客户端被信任可操作全部已注册账户。当前没有私有 TCP 传输或策略级多用户权限，不应把它当远程账户服务暴露。

## 修改已运行的机器人

配置始终是声明的唯一来源：改完配置、停机、重新启动，引擎在启动时把配置与账户已登记的声明比较，受控地应用能安全应用的改动并留下审计记录，不安全的改动以 `registration_change_refused`（命令行退出码 3，`detail` 为规则码，`field` 为首个字段）拒绝并逐字段说明原因，账本与登记保持原样。

| 想做的事 | 怎么改 | 规则 |
|---|---|---|
| 加品种 | `pairs` / 策略 `pairs` 加品种 | 总是可以 |
| 去掉品种 | 从配置删除 | 该品种无持仓无挂单；且声明包含账户的全部策略 |
| 加资本 | 提高 `wallet_amounts`（或账户的 `wallet_amounts`） | 真实账户：场所已结算现金必须覆盖新值（先充值）；模拟盘：差额记为入金。差额以精确的现金事件入账，不用容差 |
| 减资本 | 降低 `wallet_amounts` | 策略空仓，被移除部分是未占用现金 |
| 改杠杆 / 保证金模式 | `leverage`、`margin_mode` | 该品种空闲（无持仓无挂单） |
| 提高风险上限 | `max_account_margin`、`max_virtual_gross`、策略上限、更低的 `margin_rate` | 总是可以 |
| 降低风险上限 | 反向修改 | 对应策略或账户空仓 |
| 模拟盘手续费、滑点、`position_mode`、`paper_funding` | 对应配置键 | 账户空仓且无挂单 |
| 改交易所、品种描述 | | 不支持，需要新账户 |

另有两条限制：声明只包含部分策略（多个机器人共用一个 Hub，各自只写自己的策略）时，只能改自己策略的本金与上限和增加品种，账户级改动（资本、账户上限、模拟盘设置）被拒绝为 `registration_partial_declaration`；另一个机器人已连着账户（外部 Hub 在运行）时，账户级与品种改动被拒绝为 `registration_hub_busy`，需要先停掉 Hub 再启动。只有以自定义 `live_provider` 嵌入的生产账户（自带账本）仍是不可变基线，改动需要新账本；`bot trade` 的 prod/test/dry_run 实盘与开发端受管模拟盘都走 Hub，适用上面的规则。

加减资本时，账本对现金差额零容差，所以引擎只在“差额只可能是入金/出金”时才把场所现金与账本现金的差额记为划转：真实账户必须无持仓、无挂单（否则差额可能是漏记的成交、手续费或资金费），不满足时拒绝该资本变更并说明原因，账本不动；先平仓再改，或先让账户自己对账。差额为 0（资金全部来自已有的未分配现金）的加资本不受持仓影响。

每次应用都是一个修订：账本里的登记记录与 `<数据目录>/execution/<账户目录>/registration-audit.jsonl` 逐行记录修订号、时间、操作者（系统用户@主机）、每个字段的旧值与新值和规则码。进程在中途崩溃也安全：下次启动收敛到同一结果，不会重复入账。

启动前用 `bot tool validate-config --for live --json` 预览：每个 Hub 账户的 `execution[].registration` 给出逐字段的已登记值、配置值和判定——`will_apply`（会应用）、`will_refuse`（一定拒绝）、`decided_at_start`（取决于启动时账户状态，如是否空仓）、`unchanged`；没有数据目录、账户尚未登记时分别以 `status: no_data_dir` / `no_registration` 明确说明。报告用与启动相同的比较（同一条规则、同一判定类别）：账户资本、每个策略的本金与上限、杠杆、持仓模式、模拟盘现金/手续费/滑点/资金费、风险上限、品种的增删都会逐项给出。只有品种描述（tick、step、合约面值，启动时才从场所加载）列在 `not_compared` 并附原因。

## 多策略与挂单

同一物理账户只应有一个发送 owner。TS/factor 各自保留预算和虚拟仓位，账户内先净额抵消，只为剩余差额向交易所下单；这不提供交易所余额隔离。同一策略在同一计划内平多头 lot 与空头 lot（如“全部平仓”，或多头止盈与空头止损同一 tick 触发）时，两个 lot 在内部同价平仓，不产生交易所订单；同一策略的其他相反意图（双向开仓、翻转）不会内部互抵。需要独立资金与风险边界时使用不同物理账户。

首次注册建立账户资本、风险与 instrument 的登记声明。后续机器人只能从未分配现金追加策略，不能更换他人的声明，也不能借此动态扩展主机未安装的 instrument。重启保持账户、策略 ID、声明和本地 journal 稳定；不要通过改名逃避恢复。复制同一 journal 启动两个写者会触发锁/epoch 冲突。

挂单和保护由账户继续推进，即使发起机器人断开。软件保护依赖 Hub 运行和可见报价；执行以独立 REST 盘口快照为准，不能保证捕获两次快照间的短暂穿越。原生保护还要求适配器明确证明能力。`cancel_entry` 只撤剩余入场，不平已成交仓位；平仓是独立的退出请求。接受命令、撤单返回或机器人显示更新均不能代替最终成交/撤单证据，回调也可能重复交付。

## 运行与排障

**dry_run 的模拟成本。** 纯时序账户的模拟手续费取账户下单场所会话对应的 `venues.<场所 id>.fees.<市场 type>.taker`（可被该市场的 `options` 覆盖；同一账户经多个不同会话交易同一场所时启动报错），所有成交按该费率计；未配置时按 0 计并在启动时告警。成交价取实时盘口的买一/卖一（买入按卖一、卖出按买一），不再额外叠加滑点。含因子策略的账户使用策略自身的 `fee_rate` / `slippage_rate`。模拟成本是 dry_run 账户注册内容的一部分：修改费率后，已有的 dry_run 账本会因注册内容不一致而拒绝启动，需要清空该账户的 dry_run 账本（数据目录下 `execution/` 中对应账户的目录）后重新开始。

- **时钟**：盘口带的是场所自己的时钟读数。场所提供时间端点时（Binance、Aster：banexg `ServerClockFetcher`），在一次请求前后测出主机与场所的偏差（每 5 分钟重测），先把盘口时间换算到主机时钟再判断，所以主机时钟比场所快或慢几秒都不影响；换算后仍比接收时间晚超过 1 秒、或比报价 TTL 更旧的盘口会被拒绝。SDK 因应答没有时间戳而自己盖章的盘口（Binance 现货）按主机时钟原样判断。没有时间端点的场所，主机时钟比它慢超过 1 秒时返回带类型的时钟错误，写明盘口领先的毫秒数与容忍值（`execution: venue book is N ms ahead of the host clock (tolerance 1000 ms) ...`），不再是笼统的过期时间戳文本；`tool check-account` 报告测得的 `clock_offset_ms`，超过 1 秒给出警告。请在主机启用 NTP 等时间同步。
- **机器人只看到笼统错误**：机器人报 `hub operation failed; inspect account recovery state before retrying` 时，具体原因（可能含凭据信息，因此不回传）只写在 Hub 进程日志里，形如 `hub operation failed operation=... error=...`，请到 Hub 日志查看，而不是机器人输出。
- **入场数量与最小下单量**：机器人把策略入场请求换算为下单步数。若请求给出下单数量（`Amount`），按数量计；否则按金额 `LegalCost`；两者都没有时，金额 = 策略资金 × 单笔比例 × `CostRate`（未设置按 1）。其中单笔比例为 `stake_pct / 100`；`stake_pct` 为 0 时取 `stake_amount ÷ 策略资金`，策略资金为账户初始净值乘该策略的 `capital_weight`。金额再按“数量步长 × 合约面值 × 参考价”折成步数（向下取整）。步数小于 `min_steps`、名义额小于 `min_notional`，或超过该策略的 `strategy_gross_limit` 时，该入场被丢弃，机器人记录告警 `entry rejected: size below the tradable minimum or above the strategy allowance` 并继续运行。出现此告警时请调大 `stake_pct`/`stake_amount`、策略资本或请求金额。Hub 净额后实际要下的差额低于交易所最小值时同样被拒绝并丢弃，不会重发。
- **入场被拒绝时**：默认 Hub 路径下，账户 owner 拒绝的新入场（限价不在价格 tick 上、超出策略或账户的敞口/保证金预算、现货品种做空、同一策略同一计划内方向相反的开仓或翻转、账户未就绪 `account_not_ready`、入场信号已过期 `stale_entry`）会被丢弃并记告警 `hub rejected an entry; it is dropped, not retried`，机器人继续运行，账户不会因被拒的入场而冻结，该入场也不占用当根 bar 的开单名额。网格或多 lot 策略中，同一策略的反向入场可能在止损（减仓）之后晚一个 tick 才下，减仓总是先执行。已被接受、仍在挂单中的入场若之后在账户自主推进时被拒，会被 owner 终止（审计中记录拒绝原因）而不是冻结账户。退出、改单和保护变更被拒不会被丢弃，仍使机器人报错停止，以免持仓无人管理。
- **账户未就绪与瞬时故障**：私有报告 worker 遇到网络失败、超时、限流、临时封禁、交易所过载、结果不确定或账户盘口尚不可见/过期等瞬时读失败时，不冻结账户也不停止：本轮跳过，账户在恢复前未就绪，新入场以 `account_not_ready` 丢弃（机器人继续运行）。Hub 日志在开始时记 WARN，持续超过 1 分钟记 ERROR，恢复时记 INFO；限流按交易所 Retry-After（缺省 30 秒）暂停定时对账和账户变动触发的对账。其他错误仍会冻结账户，并记 ERROR `account frozen by the private report worker`（含原因与错误）。真实的资金差异（如外部划转）同样冻结。
- **解冻后不补发**：账户冻结期间提交（或冻结前提交但账户尚未接受）的时序入场，解冻后以 `entry_before_unfreeze` 拒绝，不会发往交易所；策略与其他拒单一样收到通知（`EvtOrderRejected`、拒单计数），看板拒单记录中可见。分开部署 Hub 时机器人与 Hub 的升级顺序不限，两者都升级后该保护才生效；未升级的机器人照常交易，但它在冻结期间提交的入场解冻后仍可能发出（已升级的 Hub 记告警）。Hub 降级到没有该保护的版本时，已升级的机器人照常交易：旧 Hub 因不认识该次数而拒绝的命令会去掉它重发一次，排在后面的平仓照常发出，机器人记告警。
- **入场信号过期**：时序入场的信号时间早于 max(2 × 周期, 2 分钟) 时，账户 owner 以 `stale_entry` 拒绝该入场（机器人丢弃并继续）；已被接受的命令重放仍幂等。机器人重启时对每条重发的冻结命令记 INFO `hub resends a frozen command`。
- **对账与请求权重**：账户全量快照（余额、持仓、全部普通与条件挂单）每 30 秒一次，账户变动推送、订单回报和瞬时故障时会提前；其间每 5 秒只推进挂单。资金费不每 5 秒拉取：对账发现已结算的现金差异时按需拉取并重试一次，否则至多每 5 分钟一次。账户行情的 REST 快照与 websocket 订阅均请求 5 档深度，同一品种的 REST 快照间隔不小于 min(TTL/4, 1 秒)；交易所报告该档位无效时退回 SDK 默认深度。请求权重由同一主机上的所有进程共用，同机还有其他进程时请为交易所限额预留余量。
- **注册报 `[position_mode_mismatch]`**：交易所账户的持仓模式不被该账户的 `position_mode` 接受。切换账户模式（Dashboard「持仓模式」，或 `bot tool position-mode`；交易所要求没有持仓和挂单），或修改 `position_mode`。
- **`execution.instruments` 的键必须是品种在数据库中的真实 SID**：键写错时机器人以 `kline ingress emitted foreign source/SID` 停止；请用数据库证券主表中该品种的 `sid`（TimescaleDB 为 `instrument` 表，QuestDB 为 `instrument_q` 表）。
- **Dashboard**：时序、因子、混合机器人在配置了 `api_server.enable: true` 时启动 Dashboard；多个账户共用一个端口，见 [Dashboard API](./dashboard_api.md#多账户)。访问需带 `X-Authorization: Bearer <token>` 和 `X-Account`。余额取自执行账本，只显示结算币种一行；Hub 机器人（含单进程实盘）没有账户凭据，交易所原始订单/持仓/收益流水及对账单下载由账户所在的 Hub 代为查询（模拟账户没有交易所数据）；`/close_exg_pos` 仍被拒绝，请用策略订单的平仓。
- **不生效的配置**：`pairlists`（在旧路径下本会选品时）、`pairmgr.cron`、`min_open_rate`、`charge_on_bomb` 被忽略，启动时各记一条告警；`--out` 被拒绝；品种在启动时固定，策略动态 `UpdatePairs` 及 `pairlists`/`pairmgr` 轮动不可用。详见[配置](./configuration.md)与[实盘能力支持矩阵](./live_trading.md#实盘能力支持矩阵)。
- **通知**：见[消息通知](./notifications.md)；消息异步排队，依赖旧钱包的维护任务（选币轮动、余额轮询、触发单校验、钱包快照）不运行。
- **停止**：`hub` 与 `trade` 都响应 SIGINT/SIGTERM（Ctrl-C 或 `kill`）；Hub 退出时会删除自己的 socket。机器人退出原因记录在日志 `time-series robot stopping: ...` 中。

订单被场所拒绝、限流或结果未知时的处理（含下单速率保护 `order_guard`）见 [实盘交易·订单提交失败策略](/zh-CN/guide/live_trading)。被拒绝的委托不会被 20ms 的 owner tick 重新规划；结果未知的订单永不重发。

## 重启与恢复

- **仅机器人重启**：保留 Hub 与其账户，让机器人使用原配置和 journal 重连。Hub 中的账户、报告循环、公共时钟和挂单保护继续存在；客户端断开不会自动销户或平仓。
- **Hub 重启**：保留整个执行目录（每个账户一个子目录，内含主机声明 `host-declaration-v1.json`）、SQLite（含 WAL sidecar）、paper 日志和机器人 journal。`accounts.json` 只保存无凭据身份，恢复后账户为 `waiting_authentication`，此时本地保护未激活。必须让机器人再次注册认证，恢复并对账成功后才能恢复账户运行；所有机器人离线时没有自动凭据恢复保证。
- **paper 恢复**：再次注册后恢复模拟订单、现金和成本。日志缺失/损坏，或初始模拟现金、费用、滑点/模型变化会拒绝恢复。不要删库当作“重置”来规避冲突。
- **残留 socket**：先确认旧 Hub 已停止并释放账户发送权，再处理残留路径。启动器不会自动删除已有 socket 或接管旧 owner。

发送超时或撤单结果不明会保留 `Unknown`/`CancelPending` 等状态并阻止普通增减仓。用原命令 ID 和相同内容恢复/重试，不要生成新单规避不确定结果。等待稳定 client ID 查询、完整成交历史和账户对账；一次“未找到”不能证明未成交。报告/恢复失败可能持久冻结账户，不要直接修改 SQLite 状态或清除去重记录。

**风控冻结的查看与解除**：账户冻结后拒绝新开单，冻结状态写入账户存储。Dashboard 的“风控”页显示触发时间、来源和原因；管理员重新输入密码后点“核对并解除冻结”，Telegram 用 `/unfreeze`。解除不是强制清除标志：程序会重新向交易所核对订单、资金费、现金和持仓，全部一致才解除并恢复账户报告；不一致时保持冻结并给出原因，请先按原因处理（例如划回资金或处理手工下的订单）。重启进程时的启动对账按同样的标准处理；若账本与交易所不符，进程照常启动，但账户处于冻结状态。机器人数据源或订单管理器出错引起的冻结（`factor-source-error`、`time-series-source-error`、`time-series-hub-facade-error`、`time-series-environment-end-error`）不会自动解除：排除故障后重启进程或手动解除；其他原因在账户与交易所核对一致后自动解除。冻结期间机器人不发送任何订单，包括平仓和由程序监控的止盈止损；已挂在交易所的订单仍然有效。

**在交易所手动撤单**：直接在交易所撤掉机器人挂着的限价单，机器人视为该请求取消（`venue_canceled`）：已成交部分保留，未成交部分不再重挂；被撤的是限价出场单时仓位保留，策略收到一次拒绝通知；由止盈止损触发的出场会按保护单重试规则再试（默认间隔 1 分钟、最多 3 次）。出场单被撤而仓位仍在时记 ERROR 日志，请确认该仓位是否还有保护。`order_mode` 只决定限价单挂在本地还是交易所，两种模式下行为一致。

**在交易所手动平过仓位时：以交易所为准对齐**。在“风控”页点“预览与交易所对齐”（管理员），页面列出机器人之外成交的订单（价格、数量、手续费取自交易所成交）、将被扣减的策略持仓、已实现盈亏和对齐后的现金；核对后输入密码确认；确认后若交易所事实又有变化，不会写入，需重新预览。对应订单在机器人侧记为平仓（退出标签 `third`，平仓时间与交易所订单号取自交易所成交，多笔订单号以逗号分隔）。以下情况不会写入任何数据，需先在交易所处理：存在非机器人下的挂单；交易所的仓位超出“平掉机器人仓位”的范围（手动加仓且未配置 `take_over_strat`，或反向开仓）；现金差异无法用订单成交解释（出入金、划转）。部分平仓按策略、lot 顺序扣减。

**告警通知**：配置了接收 `exception` 消息的通知通道时，账户被冻结（含启动时即冻结）会发一条通知；机器人的止盈/止损/出场限价单（含交易所原生条件保护单）被交易所撤销或拒绝时也会通知，停机期间发生的在下次启动时通知。独立 Hub 部署下由连接 Hub 的机器人转发 24 小时内的记录。仪表盘“概览”和“风控”页也会列出 24 小时内的丢失记录。其他入场单撤销只记日志。

`dry_run` 账户的资金费在账本与模拟场所按同一规则舍入。账本里存有未舍入资金费尾差的模拟账户，会在对账时自动记一笔修正，无需手工处理；真实账户的现金差异不做任何自动修正。

**启动时遇到交易所限频**：启动阶段的市场表、账户深度（含订阅）、数据预热、交易对过滤的 K 线、订单恢复和对账读取被限频时，程序按交易所给出的等待时间（至少从 5 秒起翻倍）重试，最多 6 次、累计 5 分钟，日志记 WARN。仍被限频则带着阶段名报错退出；请等限频解除后再启动，不要让守护进程无间隔地反复拉起。运行中行情深度订阅断开后按递增间隔（最长 30 秒）重订阅；深度、订阅或价格刷新被限频时都按交易所给出的等待时间暂停请求。

若 `Rejected` 后出现迟到成交，当前没有支持的重开操作命令，反复重启也不能修复：停止该账户的新策略提交和所有发送进程，等待退出后备份数据库及 WAL、脱敏日志与订单/成交证据，交由维护者审计修复。保持冻结，不能重复下单或把同一成交重复记为外部仓位与策略成交。已接受但中断的 policy 入场撤销也没有通用人工完成工具，应报告并保留证据。

停止 Hub 会停止并等待账户工作；停止前核实真实持仓、挂单和保护安排。模拟盘与单元测试只证明软件合同，不能证明真实交易所、收益、容量或滑点已经验收。

## 文件增长与自动维护

- **机器人 journal**：已完成的命令保留 24 小时（超过 5000 条时从最旧的开始提前清理）后从 journal 移除；仍未完成的命令、所属订单仍开放或有未交付回调的命令永不移除。移除后同一 `CommandID` 再到达会被拒绝（`ErrCommandRetired`），不会再执行一次；此时审批证据显示为 `hub_expired`（结果已无法从 journal 得知，审批保持原状态）。若命令表被未完成命令占满，不会驱逐，日志出现 `code=journal_commands_over_cap` 的告警，应检查为何命令长期未被 owner 接收。
- **SQLite 文件**（执行账户库、订单库 `trades.db`、发布库 `banpub.db`）：新建的库使用增量 auto-vacuum，清理（如旧版本遗留的空闲节拍计划、权益快照保留策略、删除任务）释放的页会分片还给文件系统，`-wal` 文件随之缩小，不需要离线 `VACUUM`，也不影响下单延迟。旧版本创建的库在升级后第一次打开时自动转换一次（一次完整重写：大约需要库大小 2.5 倍的空闲磁盘，超过 4 GiB 的库不自动转换）；磁盘空闲不足、库太大或文件正被别的进程写入时会在日志里记 `sqlite space reclaim skipped` 与原因并保持原样，交易照常。转换在打开时完成，期间机器人尚未开始交易；崩溃或断电不会留下损坏的库（SQLite 的 VACUUM 是单个事务）。
