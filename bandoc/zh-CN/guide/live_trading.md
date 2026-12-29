---
title: "实时模拟与实盘部署"
---

`bot trade` 从同一份 `run_policy` 启动时序、因子或混合策略。默认生产与实时模拟通过 Hub 进行共享账户执行：未设 `execution.hub_socket` 的单独时序运行不需要单独进程（`bot trade` 在进程内承载 Hub）；因子、混合运行以及设了 `hub_socket` 的运行须先启动 `bot hub`，再启动机器人。一次运行可以包含多个市场：每个账户经 `accounts.<name>.venue` 与 `market_type` 绑定一个场所会话（一个下单场所的一个市场类型），只交易该会话的市场，其余市场只读数据（多场所、同一场所现货加合约的账户写法见[多市场](./multi_market.md#账户与下单场所)）；不属于账户市场的品种、没有下单场所的市场的品种在下单时被拒绝并记告警，其他品种照常交易。单腿期权与债券支持实盘（见[期权与债券](./options_bonds.md)）。本路径不代表真实交易所端到端已验收。完整账户声明和恢复步骤见[共享账户与 Hub](./execution.md)。

:::caution[运行前核查]
先验证策略、数据、账户单位、资金费和风险限额，再用实时模拟验证运行流程。生产必须通过真实会话能力检查与启动对账；软件保护依赖 Hub 和行情可用。修改环境名或 API 密钥不能代替验收。
:::

## 1. 编译
**从WebUI编译**  
您可执行`bot`直接启动WebUI，然后打开[/zh-CN/setting/](http://127.0.0.1:8000/zh-CN/setting/)，左侧选择【编译代码】，右侧选择目标系统和架构，执行编译并下载即可。

**从终端编译**  
`GOOS`的可选值：linux, darwin, windows, ...  
`GOARCH`的可选值：amd64, arm64, ...

```shell title="Linux"
export GOARCH="amd64"
export GOOS="linux"
go build -o bot
```

```shell title="MacOS"
export GOARCH="amd64"
export GOOS="darwin"
go build -o bot
```

```shell title="Windows Power Shell"
# build for windows
$env:GOARCH="amd64"
$env:GOOS="windows"
go build -o bot.exe

# build for linux
$env:GOARCH="amd64"
$env:GOOS="linux"
go build -o bot
```

```shell title="Windows CMD"
# build for windows
set GOARCH=amd64
set GOOS=windows
go build -o bot.exe

# build for linux
set GOARCH=amd64
set GOOS=linux
go build -o bot
```

## 2. 编辑配置

上传包含已注册策略的可执行文件到 `/ban/bot`，准备 `/ban/data`：

```sh
mkdir -p /ban/data
export BanDataDir=/ban/data
/ban/bot init
```

编辑 `config.local.yml` 的市场、数据库和策略设置。默认依次加载 `config.yml` 与 `config.local.yml`，后者优先；额外覆盖文件可重复传 `--config`。账户凭据仅放在机器人配置中，Hub 自身配置提供公共市场、数据库与发送租约。

场所网络代理读取 `venues.<场所 id>.proxy`：写 `no` 表示不使用代理；留空时启动阶段自动探测一次环境变量/系统代理，之后各交易所共用该结果，探测后修改系统代理需重启才生效。详见[网络代理](./configuration.md#网络代理)。

实时模拟选 `env: dry_run`；持有永续时 `execution.funding_policy` 取 `venue-rate`（缺省，Hub 每分钟读取场所的真实资金费率并按与回测相同的规则记账，不补记 Hub 停机期间错过的结算；场所没有资金费率接口时回退为零并在日志给出告警）或显式的 `explicit-zero`（不计资金费，日志提示）；生产选 `env: prod`、真实账户凭据与 `required-stream`。纯时序机器人不必手写执行声明：引擎从普通配置（`pairs`、`wallet_amounts`、`leverage`）推导执行单位、资本、风险上限、账本与租约路径，写了的 `execution` 键覆盖推导值；最小配置、推导公式、多机器人共用 Hub 的账户身份规则见[共享账户配置步骤](./execution.md#最小配置-由引擎推导执行声明)，`bot tool validate-config --for live --json` 的 `execution[]` 显示实际生效的声明。未配置 `execution.hub_socket` 的纯时序运行在进程内托管 Hub；因子与混合策略、以及配置了 `hub_socket` 的运行，需要先运行外部 `bot hub`。`leverage`（含账户级）作为账户全部品种的固定杠杆由 Hub 账户 owner 设置到交易所，策略请求里的逐单杠杆仍被拒绝；`fatal_stop` 由账户 owner 按权益回落执行。不要把旧配置直接改成 prod。详见[配置文件](./configuration.md)及[共享账户配置步骤](./execution.md#配置与启动)。

同一物理账户可由多个策略/机器人共享一个 Hub，保留各策略预算与持仓归属；不要让独立发送进程争用同一账户。独立资金边界使用不同子账户。多个机器人使用稳定、互不冲突的策略 ID，启动后核实归属和预算。

## 3. 启动 Hub 和机器人

未设 `execution.hub_socket` 的单独时序 `bot trade` 自己承载 Hub，不需要本节内容（见[共享账户与 Hub](./execution.md)）；本节其余部分针对外部 Hub。

`hub` 同时托管公共行情与私有账户执行，`spider` 是它的别名。注册的自定义时序数据源可自行回填和订阅，不依赖公共 Spider；账户执行仍按所选 Hub/provider 路径运行。公共行情默认 `127.0.0.1:6789`，私有 socket 默认 `/ban/data/execution/hub.sock`，两者不能互相替代。

行情服务（spider）与机器人之间使用带版本号的二进制帧协议，两端必须同时升级到同一版本；版本不符时连接会被拒绝并在日志中说明。实盘接入的并发度由配置 `ingress_workers` 控制（默认 CPU 核数）。

启动前可先做两步只读预检（详见[CLI JSON 契约](./cli_json.md)）：`bot tool validate-config --for live --config live.yml --json` 静态检查 `trade` 启动前不需联网的全部规则（运行计划、策略、`prod`/`test` 凭据字段、API 访问与角色、通知渠道），不要求时间范围（`trade` 与 `hub` 启动时同样不要求，二者与该预检用同一组加载选项 `entry.LiveLoadOptions`），不连网络和数据库；`bot tool check-account --config live.yml --json` 按配置 `env` 对应的凭据（`prod` 或 `test`）联网体检账户（凭据有效性、交易权限、持仓/保证金模式、余额；按配置为账户声明的市场类型逐个检查，`--type` 可指定类型或 `all`），`dry_run` 账户没有凭据而被跳过，不下单、不取账户租约，可与运行中的机器人并行执行。

`trade` 启动时（内嵌账户；Hub 账户在注册时由 Hub 检查）对每个账户运行同一套账户检查，规则如下：

- 账户交易的每个市场类型都检查，任一类型失败即整个账户失败，机器人不启动。
- 检查无法执行（场所不可达、凭据被拒、市场表或余额读取失败）按失败处理，不会跳过后继续启动。
- 只有无可交易之物才不检查：`dry_run`，以及没有任何带券商的市场绑定的账户。
- `wallet_amounts` 是分配给该账户的资本（含义与首次建账时的余额检查见[共享账户与 Hub](./execution.md)），每个账户只与自己结算币种的资本比较（`accounts.<名>.wallet_amounts` 优先，否则根级 `wallet_amounts`）：账户只交易一个市场类型时，该类型钱包的余额须不低于资本的 1/3；交易多个类型时，取其中余额最大的钱包比较（金额不在钱包之间拆分）。Hub 账户注册时做同样的 1/3 检查，并在账本首次建立时要求真实余额不低于资本。
- 多个账户的机器人同时启动时，全部账户通过检查之前没有机器人继续启动；一个账户失败则全部停止。
- 一个执行账户只驱动一个场所会话：账户没有写 `venue`/`market_type` 而运行有多个场所或同一场所有多个市场类型时，`bot tool validate-config --for live` 与启动都以同一个规则拒绝（`account_venue_invalid`、`account_market_type_invalid`、`account_session_ambiguous`），现货加合约要为每个市场类型配置各自的账户并写 `market_type`。

先按共享账户指南准备完整 `hub.yml` 和 `live.yml`。首次启动在前台检查 Hub 监听、账户注册、恢复/对账和策略预热；通过后可转入进程管理器或后台运行并保留 stdout/stderr：

```sh
nohup /ban/bot hub --datadir /ban/data --config /ban/hub.yml > /ban/data/hub-console.log 2>&1 &
# 确认 Hub 已监听后再执行
nohup /ban/bot trade --datadir /ban/data --config /ban/live.yml > /ban/data/trade-console.log 2>&1 &
```

不要同时启动相同 socket 的 hub 和 spider。Hub 不可用、能力不完整、声明冲突或对账失败时应处理报错，不会回退本地发送或自动改用 paper。`trade --dry-run` 只对含因子的配置有效，执行历史 events 回放；实时模拟使用 `env: dry_run`，不传该标志。

停止单个机器人不会自动平仓，Hub 继续处理账户已有挂单和保护。Hub 重启后等待机器人重新认证，认证前本地保护未激活；保留执行目录和 journal，按[恢复步骤](./execution.md#重启与恢复)操作。不能把进程存在当作账户已恢复。

内嵌生产时序机器人（自定义 `execution.live_provider`）无需单独的 Hub 进程，恒使用进程内 Hub 订单管理器（`execution.ts_facade` 不是配置键，配置它会报错）；同账户混合因子+时序机器人的时序部分也使用它（混合回放使用同一个订单管理器，仅提交方式不同）。详见[执行](./execution.md)。

### 用开发端导出部署包

开发端 WebUI 可以一键导出可直接部署的实盘包，无需手工编译和编写配置。选择目标系统（Linux 或 Windows）与架构（amd64 或 arm64），可选填服务器域名或 IP、Dashboard 端口、用户名、登录验证码（默认内置工作量证明，无需注册任何服务；可选 Cloudflare Turnstile 密钥，或不启用），以及是否把交易所密钥写入包内（默认不写）。导出任务在后台交叉编译当前策略工程并打包，进度可在任务中心查看，完成后下载 zip。

导出时界面**只显示一次**访问密钥（`bbk_` 开头）、访问地址提示和连接码；包内与开发端只保存它的 bcrypt 哈希，无法找回，丢失需重新导出。导出过程中刷新页面后，再次打开导出对话框即可接续同一次构建；在复制密钥或关闭对话框之前仍可看到密钥（重启开发端后丢弃）。同一时刻只允许一个构建，超过 10 分钟会超时，可手动取消。包保存在数据目录的 `deploy-packages/`，24 小时后自动清理。

zip 顶层为 `banbot-live/`，包含：

- 目标平台的二进制（含当前全部策略）和 `data/` 数据目录；
- `config.yml`：由当前工作区配置生成的 `env: prod` 实盘配置，`api_server` 监听 `0.0.0.0`，带随机 JWT 密钥、一个用户（默认 `bot`，对所有可交易账户拥有 `trade` 角色）和 `CORS_origins`；交易所密钥、数据库连接串、通知令牌均为 `${BANBOT_...}` 环境变量占位，开发端专属项已移除；
- `config.local.yml`：仅在勾选写入密钥或提供 Turnstile 密钥时出现，权限 0600；勾选写入密钥时 README 顶部有醒目警告；
- Linux：`start.sh`（前台运行）、`banbot.service` 与 `install-service.sh`（安装 systemd 服务，可 `--uninstall`）；Windows：`start.bat` 与 `install-service.ps1`（注册开机启动的计划任务，可 `-Uninstall`）；
- 中英文 `README`、`MANIFEST.json` 和 `SHA256SUMS`。

在服务器上解压后，按 README 填写密钥环境变量（`banbot.env` 或 `env.bat`，或 `config.local.yml`），确保数据库可达并放行端口，运行启动脚本即可。数据库、Hub 与行情服务需要自行准备，导出的配置沿用开发端的设置。

启动后可在浏览器直接打开 `http://服务器地址:端口/dash`，用用户名和访问密钥登录；也可在开发端 WebUI 的「接入」表单填入地址、用户名和访问密钥，或粘贴连接码。开发端 WebUI 的来源（如 `http://127.0.0.1:8000`）需自行加入 `api_server.CORS_origins`。默认是明文 HTTP，建议放到 Cloudflare 或反向代理的 HTTPS 之后。导出包默认启用内置工作量证明登录验证码（`api_server.pow_captcha`），它只抬高猜密码的算力成本，不能证明访问者是真人，需与登录锁定和强访问密钥一起使用；Turnstile 为可选替代方案。升级时重新导出并只替换二进制，保留 `data/` 与 `config.local.yml`；更换访问密钥可重新导出，或把 `pwd_hash` 改为 `"${BANBOT_DASH_PWD_HASH}"` 并在环境变量中提供新的 bcrypt 哈希。

### 开发端部署向导

用包含策略的二进制启动开发 Web，绑定 `127.0.0.1` 并设置 `--password`。以用户 `banbot` 登录，打开开发端的交易页。选择已编译的时序策略、完成的回测或成功的优化试验，再选择专用模拟账户和空闲的仪表盘端口。研究结果的配置和参数由当前运行的二进制执行。

模拟账户须在当前工作区配置，且在同机 Hub 上以 `dry_run` 环境注册就绪。配置中填写 Hub socket 和模拟账户的执行声明，仅给该账户配置仪表盘登录用的 `api_server.pwd_hash`，省略交易所凭据。受管机器人使用工作区的行情服务地址 `spider_addr`。对于含 `$` 的 bcrypt 哈希，可让 YAML 引用环境变量，例如 `pwd_hash: "${PAPER_DASH_HASH}"`。

预检通过后启动机器人，保留运行 ID 以便回查。仪表盘就绪后使用模拟账户名和对应密码登录。运行页显示诊断日志和停机阶段，点击停止会请求机器人优雅退出。支持在同一工作区恢复查看历史运行。

重新构建当前策略二进制后，重启开发 Web 并重新生成预览。如果启动 30 秒后仪表盘仍未就绪，向导会请求优雅停止，并在机器人退出后记录启动失败。

实盘预览需另选账户与环境。按检查单核对账户权限、资金费与审计配置。实际启动继续通过前面的 CLI 流程完成。

## 订单类型的实盘行为

Stop-Limit 入场、OCO 组、多级止盈和追踪止损在回测与实盘（含实时模拟）均可用，字段见[自定义策略](./strat_custom.md)，回测撮合方式见[回测指南](./backtest.md#撮合语义)。实盘需注意：

- 止损、止盈和追踪止损由 `execution.protection_mode` 决定：`software` 由 execution 引擎按价格监控触发（未设置时随 `execution.order_mode`：`local` → `software`，`exchange_first` → `native_preferred`），`native_preferred` 在适配器支持时优先挂交易所条件单，不支持时回退为引擎监控；追踪止损目前仍由引擎监控。程序停止期间 Hub 继续处理账户已有保护，Hub 不可用时本地保护不生效。
- OCO 组内某挂单入场成交后，同组其余未成交挂单被撤销，出场标签 `oco_cancel`；默认 Hub 路径上，同一 tick 内同时可执行的成员只保留创建最早的一个（详见[自定义策略](./strat_custom.md)）。
- 多级止盈在某级成交后才挂下一级；`MoveSLToBreakeven` 在该级成交后移动剩余仓位止损。
- 实盘改单（`SetStopLoss`、`SetTakeProfit`、追踪止损、入场/出场限价）异步提交。同一订单的多次修改（含同一根 K 线内、上一次仍在途时）会合并或按账户最新状态重新提交，各字段以最后一次设置为准，互不覆盖。最终无法生效时，策略收到 `EvtOrderRejected`（`Enter=false`，原因 `protection_not_applied`：止损/止盈/追踪未生效；`order_edit_not_applied`：限价修改未生效），ERROR 日志写明订单与未生效的值，订单对象恢复为账户实际持有的值；收到后如仍需要该保护，应重新设置。
- 回测专用的 `data_gap` / `delist` 强平标签与 `bt_*` 成本键在实盘不生效。

### 连续合约与除权结算

实时模拟与实盘与回测共用换月处理（`run_policy[].roll`）与到期保护（`guard_days`）：行情进程订阅连续合约映射到的真实合约，按换月表重标为连续序列，换月表每个交易日收盘后自动补齐，见[连续合约](./continuous_futures.md)。移仓旧腿先预检涨跌停、停牌与时段再发送，被拒或封板时按 K 线重试至多 `close_retry_bars` 次，用尽后持仓保留在旧合约并发出 `EvtRollClose`（`failed`）与告警；新腿只在旧腿确认平仓后开仓一次，重启在任何阶段都不会重复。除权除息、拆股等公司行为按与回测账本相同的转换登记，见[公司行为](./corp_actions.md)。内嵌 Hub 账户同样处理移仓与除权；远程 Hub 账户的结算事件（除权、日切、盯市）由机器人进程的同一结算宿主经 Hub 协议送达，与内嵌账户一致。



### 订单提交失败策略与下单速率保护

策略回调不等待场所 I/O：命令先冻结进 journal，由唯一的发送协程异步交给 owner；未被 owner 受理前订单为 pending，结果未知时为 unknown（`TSOrderMgr.SubmitState(orderID)`），对账完成后再投影。每类失败的处理固定如下：

| 失败类别 | 判定（适配器报告） | 自动重试 | 对策略的呈现 |
| --- | --- | --- | --- |
| 业务拒绝 `refused` | `SubmitReceipt{Rejected, Reason}`：场所针对本次请求作答且未创建订单（资金/保证金不足、涨跌停、不可交易、手数/最小金额、禁止做空、T+N、reduce-only、精度、账户受限、持仓模式） | 永不重试 | 一次类型化拒绝（`EvtOrderRejected`，原因 `venue_*`），对应 pending 入场/退出终结 |
| 限流/临时错误 `throttled` | `*SubmitThrottled`（场所明确限流/临时封禁，未创建订单） | 带抖动的指数退避，同一 client id；次数与总时长有上限（`order_guard.throttle_*`） | 用尽后订单以 `venue_throttled` 终结，一次类型化失败 |
| 结果未知 `unknown` | 其他错误（`CodeExecutionUnknown`、超时、写入后网络错误、5xx） | 永不重发；订单为 Unknown，阻断普通提交，由 owner 按 client order id 对账 | 订单视图为 pending/unknown（`TSOrderMgr.SubmitState`）；超过 `order_guard.unknown_deadline_secs` 后一次类型化失败 `venue_unknown_outcome`（订单仍为 Unknown，继续对账） |
| 熔断 `halted` | 账户下单速率保护跳闸（`order_guard.max_orders`/`window_secs`） | 不发送，直到显式重置；熔断状态存入账户存储，重启后仍然熔断 | 订单被 `order_halted` 拒绝；状态接口 `order_halt` 可见（`halted`、`since_ms`、`reason`、`restored`），ERROR 日志一次 |

保护性退出（止损/止盈触发）被业务拒绝后：按 `order_guard.protection_retry_secs` 间隔重新触发，最多 `protection_attempts` 次，用尽后放弃并给出类型化拒绝；入场与普通退出被拒绝即终结，下一个策略信号才会重新入场。换月旧腿平仓被拒绝：不会以毫秒节奏重发，按 K 线节奏有界重试，见[连续合约](./continuous_futures.md)。

熔断状态（含跳闸时间与原因）在拒绝触发订单之前写入账户存储，进程重启、崩溃重启或部署后账户仍处于熔断，`restored: true` 标出它来自上一个进程；存储读不出来时账户启动失败，不会默认可发送。只有显式重置才恢复发送：管理员调用 `POST /api/bot/order_halt`（请求体 `{"action":"reset"}`，`GET /api/bot/order_halt` 读取状态），Hub 账户用 Hub 协议的 `/v1/reset-order-halt`（`HubClient.ResetOrderHalt`）；重置先写存储、再恢复发送，并记入远程审计（`order_halt`/`reset`）。限流退避（`throttle_*`）与发送窗口计数不落盘：退避只是一次提交内至多 `throttle_total_ms` 的等待，场所未创建订单，重启后订单要么仍是 Prepared（以全新预算重发）、要么已是 Sending/Unknown（永不重发，按 client order id 对账）；窗口只统计最近 `window_secs` 的发送，熔断状态本身已落盘。内存账户（模拟、无存储路径）的熔断只在进程内有效。

配置键 `order_guard`（均可省略，取默认值）：`max_orders`（窗口内最大下单数，默认 300，负数关闭）、`window_secs`（60）、`throttle_attempts`（4）、`throttle_base_ms`（250）、`throttle_cap_ms`（4000）、`throttle_total_ms`（10000）、`protection_retry_secs`（60）、`protection_attempts`（3）、`unknown_deadline_secs`（900）。遗留发送器（`fenced_sender.go`）不重试（`retry=0`），也不在速率保护之内。

### 开仓闸门（只平不开）

账户有一个“是否允许新开仓”的闸门，由账户的执行 owner 强制执行，供外部监管（如 bansite）在不停机的情况下阻止新入场。闸门关闭的原因可以叠加：

| 原因 | 来源 | 持续 |
| --- | --- | --- |
| `operator` | 操作员调用 `POST /api/bot/open_gate` 或启动配置 `entry_gate.allow_open: false` | 直到操作员重新打开；存入账户存储，重启后仍关闭 |
| `loss_stop` | 亏损熔断（`fatal_stop`）暂停入场 | `until_ms` 之前 |
| `maintenance_margin` | 纸面账户权益低于持仓维持保证金 | 10 分钟，仍低于则顺延 |
| `order_rate_halt` | 下单速率熔断 | 直到重置 |

闸门关闭时：新入场被拒绝，策略收到 `EvtOrderRejected`，订单事件的拒绝码为 `entries_closed`；平仓、止损/止盈、只减仓订单和保护单照常发送；已挂起、尚未发出的入场在下一个节拍以 `entries_closed` 结束（一次）；因子/策略目标中会开仓或加仓的部分被压回当前持仓，反向目标只平到零，被压回的部分同样以 `entries_closed` 报告给该策略（日志与账户事件中可见）。接口：`GET /api/bot/open_gate` 返回 `{"allow_open":false,"reasons":[{"code":"operator","since_ms":…,"by":"…","note":"…"}]}`（每个原因含 `code`、`since_ms`，按需含 `until_ms`、`by`、`note`），`POST /api/bot/open_gate` 请求体 `{"allow_open":false,"note":"…"}`（`allow_open` 必填），需要账户角色 `operate`、`trade` 或 `admin`，并记入远程审计；`GET /api/bot/exec_status` 的 `entry_gate` 给出同样的状态。启动配置 `entry_gate.allow_open`：`false` 启动时关闭，`true` 重新打开此前存储的关闭，省略则保持已存状态。

## 实盘能力支持矩阵

实盘与实时模拟一律经 execution 模块（Hub 或内嵌账户）。下表列出各能力在该路径上的处理：**支持**；**拒绝**（启动或请求时报错）；**忽略**（配置键被忽略，启动时告警，不阻止启动）。每项的实现说明见仓库 `doc/project/05_biz_orders_live.md`「支持矩阵」。

| 能力 | 状态 | 当前行为 |
|---|---|---|
| 对冲（双向）持仓模式 | Binance（含 Aster）支持，由 `accounts.<名>.position_mode` 控制 | `oneway`（默认）只接受单向账户，`hedge` 只接受双向账户，`auto` 随账户。内嵌启动、Hub 注册与 `tool check-account` 使用同一规则并报告类型化问题（`position_mode_mismatch`、`position_mode_unsupported`、`position_mode_unknown`）。显式切换账户模式：Dashboard 看板「持仓模式」（需 `admin` 角色），或停机后 `bot tool position-mode --account <名> --set oneway\|hedge`；交易所要求没有持仓和挂单，切换后需重启机器人 |
| 现货、股票、线性与反向合约（永续与现金交割合约） | 支持（按品种） | 账户按 `execution.instruments` 与场所元数据逐品种注册；一个账户一种结算币 |
| 多腿期权、反向期权、结算币与账户不同的品种、无法解析标的的期权 | 拒绝（按品种） | 账户注册该品种时返回 unsupported 错误，期权见[期权与债券](./options_bonds.md) |
| 测试网（`env: test`） | 支持（场所有测试环境时） | 与 `prod` 同一条下单路径（先持久化再发送、对账、启动检查、持仓模式策略、多账户 Dashboard），连场所的测试网/沙盒/模拟盘；凭据取 `accounts.<name>.test`，生产密钥不会发往测试主机，反之亦然。测试网账户是独立的账户身份（账户目录、发送者租约、审批、日志都与生产分开），通知带 `[TESTNET]`，Dashboard 环境徽标显示 TESTNET。交易场所没有测试环境时启动报 `venue_no_testnet`（`tool venues` 的 `modes.testnet` 为 `false`），不会回落到生产主机。`env: test` 下行情读生产公共数据（无凭据），只有下单会话走测试网；回测等非实盘运行中 `env: test` 按 `dry_run` 处理 |
| 单笔订单杠杆、分档杠杆自动缩量 | 拒绝 | 杠杆只能按账户声明，由 Hub 账户 owner 设置；逐单杠杆被拒绝，超出交易所档位的下单由交易所拒绝 |
| 动态 `UpdatePairs`、选币轮动（`pairlists`、`pairmgr.cron`） | 拒绝 / 忽略 | 品种在启动时固定；`UpdatePairs` 返回错误，选币键告警后忽略 |
| 回测爆仓充值 `charge_on_bomb`，最小开单比率 `min_open_rate`（非 0.5 时） | 忽略 | 告警；风险由 owner 的准入与亏损熔断承担 |
| 钱包快照落库 | 拒绝（不写入） | 没有钱包快照表；权益曲线记录在 `equity_snapshot` |
| 止损/止盈/追踪止损、多级止盈、OCO、改单 | 支持 | 见上节；`execution.protection_mode` 选择引擎监控或优先原生条件单 |
| `fatal_stop` | 支持（语义变化） | 由账户 owner 按权益回落执行并持久化暂停 |
| `take_over_strat` | 支持（部分） | 外部接管记录恢复为策略订单；不会自动把交易所用户持仓生成跟踪单 |
| `close_on_stuck` | 支持 | 超时未收到 K 线时经账户订单管理器平仓（只覆盖该 runtime 已注册管理器的账户） |

## 4. 消息通知、DashBoard和监控
### 消息通知与远程控制

通过 `rpc_channels` 配置企业微信、邮件或 Telegram，消息模板、筛选和 SMTP 示例集中见[消息通知](./notifications.md)。`min_intv_secs` 与 `retry_delay` 的单位均为秒。共享账户机器人有多个账户时，Telegram 命令监听只在第一个可交易账户上运行，但命令按所选账户转到该账户自己的运行时（见[消息通知](./notifications.md)）。通知异步排队，收到消息不代表刚刚成交，部署时仍需检查账户和日志。

Telegram 自建模式配置 `token` 与 `chat_id`；未配置 token 的仪表盘中转模式可从启动日志中的绑定链接接入，`secret` 留空会生成，手动设置须为 UUID v4。中转模式需放通 `www.banbot.site` 的 HTTPS 和 TCP 6788；自建模式需可访问 Telegram API，可配置渠道 `proxy`。

`/orders`、`/close`、`/status`、`/disable`、`/enable` 等命令可能影响交易。多账户先确认当前选择的账户；通道授权不等同于 Dashboard 账户角色。先在测试账户验证通知和控制范围。完整配置见[通知指南](./notifications.md)及 RPC API。

### 信号脚本

`slot: signal` 的脚本由实盘信号运行器在 bar 收盘后（沿用 `DelayBatchMS` 等待）或按 cron 触发，只读取已收盘 K 线，可在运行中启用、热更新、回滚和停用，无需重启；脚本之间并发、单脚本串行，一个脚本失败或超时不影响其他脚本，连续失败会自动回滚到上一个健康版本。启用配置与 `ctx.state` 保存在数据目录 `scripts/signal/` 下，重启后自动恢复。

- 只含 `notify` 的脚本可直接启用；含 `trade` 的脚本只能在 dry_run/paper 账户启用，必须在 Web 或 MCP 确认，且需指定承载策略（`carrier`）与单笔上限（`max_cost`）。**真实账户（prod/test）上交易能力一律被拒绝**，接管、只读和禁止交易的账户同样如此。
- `ctx.enter/ctx.exit` 只产生意图，由远程命令服务执行（幂等、审计、再次检查账户）；每次调用最多接受 3 个意图。
- 每次 bar/cron 触发（含失败）都记入脚本的运行记录，在脚本页查看；记录保存在内存里（最多 500 条），重启后清空。
- 通知类型与 Telegram 命令见[消息通知](./notifications.md)。入口需由机器人启动流程调用 `runtime.StartScriptSignal`。

### DashBoard UI
订单页列出机器人启动以来被拒绝的开仓（为什么没有交易）；接口仍可访问但行情停滞时，各页面都会给出提示。

您可在yml中配置`api_server`，这将会在启动机器人时同时启动一个web服务，然后您可在机器人启动后通过配置的账号密码访问机器人的DashBoard，查看交易概况并管理机器人。
```yaml
api_server:
  enable: true
  bind_ip: 127.0.0.1
  port: 8001  # 需在防火墙放行或通过nginx反向代理
  jwt_secret_key: '[very_strong_secret]'
  users:
    - user: ban
      pwd: 'replace-with-a-strong-password'
      allow_ips: []  # 允许的客户端ip
      acc_roles: 
        user1: admin  # user1对应accounts中的用户key
```
需要重新输入密码的操作（审批决定、熔断复位、解除风控冻结、脚本预授权）按客户端 IP 与用户名限制失败次数（参数同 `api_server.login_guard`），锁定期间返回 429，密码正确也不放行。近 30 天内在本机器人上用密码登录或复核成功过的来源（同一 IP 与用户名）只受自己的失败次数限制，别人拿着你的登录令牌故意输错锁不住你；若已被锁且机器人重启过，从自己的网络重新登录一次即可。触发熔断不需要密码，任何时候都不会被锁。

共享账户实盘中，时序、因子、混合机器人的所有账户共用一个 `api_server`（一个端口，按 `X-Account` 分发，见 [Dashboard API](./dashboard_api.md#多账户)）；请求须带 `X-Authorization: Bearer <token>` 和 `X-Account`，详见[共享账户与 Hub](./execution.md#运行与排障)。`/api/bot` 使用 JWT，账户操作还需角色授权；`/api/kline`、`/api/ws` 默认同样要求登录，`/api/kline/csv/upload` 还要求某个账户上有 operate、trade 或 admin 角色；只有 `api_server.allow_unauthenticated_chart_api: true` 才让 `/api/kline` 与 `/api/ws` 免登录（上传仍需登录和写角色）。该开关默认关闭，公网部署应保持关闭并在反向代理处限制这些路径的来源。

概览页（`/dash/board`）按账户账本显示：
- **分币种资金**：每个币种的总额、可用、冻结、未结算（T+N 卖出回款）、待收，以及折合基准币的金额；没有汇率的币种显示“汇率不可用”，基准币合计随之显示“合计不可用”并列出缺汇率的币种，不会按 0 计入。
- **余额口径**：真实账户按交易所返回的总额（衍生品账户已含未实现盈亏）作为权益，现金 = 总额 − 未实现盈亏，可用取交易所给出的可用额；浮动盈亏不会重复计算。
- **持仓**：多空分行，列出总持仓、可卖、今仓、昨仓、均价、现价、浮动盈亏（品种结算币与折合基准币）以及品种的资产类别、合约形态与所属市场；Hub 快照只含净数量，此时可卖、今仓、昨仓显示 `-`，真实账户没有账本时只显示场所余额。
- **运行告警**：结算降级（结算事件无法应用，账本可能落后）、下单保护已触发（发单速率超限被停止，须排查后重置）、移仓失败（旧合约平仓失败，持仓留在旧合约）。
- 杠杆只在大于 1 倍时显示；回测结果页新增“委托拒绝统计”，按类型化原因（如 `below_lot`、`no_short`、`insufficient_funds`）计数；账户列表在当日盈亏缺少汇率时标出“汇率不可用”。

日常查看与控制：
- **是否在运行**：仪表盘每一页的顶栏和浏览器标签标题都显示机器人、账户和环境（模拟盘 / 测试网 / 正式）。机器人停止响应时，页面顶部出现横幅并给出最后一次响应时间，此时下方数字是旧的。
- **暂停**：概览页的“暂停 / 平仓”跳到开单控制。暂停只停止该账户开新仓，已有持仓保留并可照常出场，填 0 小时解除。平仓请到订单页使用“平仓”，发送前会先列出将平掉的订单。停止机器人本身需在运行它的机器上操作。
- **做了什么**：订单页显示每笔订单的入场与出场原因（框架内置的出场标签带说明，策略自定义标签原样显示）；订单详情显示止损、止盈触发价，未设置时显示“未设置”。
- **多账户模拟盘**：各账户有各自的订单与权益历史。只有旧版本记录的、各账户共用的历史可能含其他账户的数据，见 [Dashboard API](./dashboard_api.md#多账户)。

上面的web服务是以http启动的，建议您将`bind_ip`设为服务器本地或内网ip，以避免未授权的访问。

如果您需要从本地主机访问服务器的Dashboard，您可通过ssh连接到运行机器人的服务器，然后通过端口转发将对本地端口的请求转发到服务器端口：
```shell
ssh -L [本地端口]:[服务器bind_ip]:[服务器端口] [用户名]@[服务器公网地址]
# e.g. 
ssh -L 8001:127.0.0.1:8001 your_username@remote_server_address
```

:::tip[Tip]
如果您需要将dashboard暴露到互联网，强烈建议您通过nginx等配置https，并设置一个较强的账号和密码。
:::

![image](/img/dash_login_cn.png)
> 本地启动实盘，或ssh端口转发后，机器人的访问url都是127.0.0.1:[port]，其中port是`api_server.port`的值。  
> 如果您通过nginx反向代理，这两个地址应当是从nginx访问的地址，比如"https://bot.myserver.com/8001"

### 让 AI 操作真实账户（高级，默认关闭）

> **请先读完再开启。** AI 可能判断错误、被误导或遇到行情异常。真实账户的每一次操作都会动用真金白银，所以这个功能默认关闭，并且打开前必须满足一整套保护条件。

**它是怎么保护你的**

1. AI 只能"提申请"，不能自己下单。每个申请都要由另一位管理员在仪表盘里**重新输入密码**批准，申请 2 分钟内不批准就作废。
2. 每条规则必须写明：单笔上限、滚动一小时累计上限、**每天最多几次**、**每天累计金额上限**、规则**到期时间**（最长 30 天）、允许的交易对和策略。缺任何一项，这条规则不会被加载。
3. 金额按"价格加 0.5% 滑点缓冲"估算，批准时和真正下单前都会用最新价格重新计算，价格变化太大就自动作废。
4. 任何异常（结果不确定、连续失败 3 次）会自动**暂停该 AI** 或触发**熔断**，并给你发通知。
5. **熔断开关**：一旦触发，所有 AI 的写操作立即被拒绝（你自己在仪表盘上的平仓不受影响）。AI 自己也能触发熔断来自保，但**只有管理员输入密码才能复位**。

**开启步骤**

1. **先在模拟盘（`env: dry_run`）完整演练**：配置审批规则、让 AI 提申请、你批准、确认能成交、再试熔断与复位。没有演练过不要上实盘。
2. 多账户机器人里每个账户各自有审批服务：规则按账户（`rules[].account`）加载，批准一个账户的申请不会放行另一个账户的。每个账户的每条规则都须满足下面的硬限额。
3. 在配置文件 `api_server` 下开启：`mcp.enable: true`、`mcp.approvals.enable: true`，然后设置 `mcp.allow_real_account: true`。
4. 规则示例（金额请按你的资金自行缩小）：

```yaml
api_server:
  mcp:
    enable: true
    level: operate            # 先只给 operate（平仓、暂停开仓），确有需要再开 trade
    allow_real_account: true
    approvals:
      enable: true
      node: my-bot-1
      slippage_buffer: 0.005
      rules:
        - principal: agent1          # 给 AI 用的登录用户，账户角色必须是 guest 等只读角色
          account: my_account
          actions: [close_order, pause_entries]
          pairs: [BTC/USDT]
          strategies: [my_strategy]
          max_order: {USDT: 200}            # 单笔
          max_cumulative: {USDT: 500}       # 一小时累计
          daily_max_notional: {USDT: 1000}  # 每天累计
          daily_max_calls: 5                # 每天次数
          max_calls: 10
          max_in_flight: 1
          valid_until: "2026-12-31T00:00:00Z"   # 最长 30 天，到期需要重新设置
```

5. 重启机器人，看启动日志。出现 `agent approvals are ENABLED on a real account` 才算开启；如果日志列出缺项，会保持关闭。
6. 小额起步：先只放 `close_order`、`pause_entries` 这类**减仓/暂停**动作，运行一周没问题再考虑 `force_enter`。

**限额建议**：单笔不超过总资金的 2%，每天累计不超过 5%，到期时间设一周左右，用完了再续。

**紧急情况**

- 接口 `POST /api/bot/kill_switch`（请求体 `{"action":"trip","reason":"原因"}`，需要带管理员或交易角色的仪表盘登录令牌）：触发立即生效，重启后仍保持。
- 在数据目录创建空文件 `mcp-approvals.block` 同样会触发熔断；要复位必须先删掉该文件。
- 复位需要管理员重新输入密码。复位前先查清 AI 为什么被熔断。

### 查询运行证据

从策略任务或订单详情的关联链接进入 K 线、时序、日志、审计或执行页。链接保留所属节点、账户、标的和选中的时间窗。打开分享链接前，需要在自己的仪表盘登录同一节点及账户。

订单详情显示已有生命周期证据。日志按已载入的进程日志匹配，审计按账户和订单 ID 或任务定位最近记录。执行页显示当前账户的在途和未确认委托、未归属仓位、最近一次亏损熔断，以及机器人和 Hub 所有者的停机阶段。

### 监控存活
`check_bot.sh` 只按命令行中的配置文件名判断进程存在；下面的 `live` 对应 `live.yml`，不是 `trade` 子命令。还应监控 Hub 的恢复告警、账户冻结和行情可用性；进程存活不能证明保护有效。

您可使用`crontab`定期执行仓库中的[doc/check_bot.sh](https://github.com/banbox/banbot/blob/main/doc/check_bot.sh)脚本（先复制到服务器，下面以 `/ban/check_bot.sh` 为例），检查机器人存活情况；进程状态变化（运行/停止）时才发送邮件通知。
```shell
# for centos 8
dnf install mailx
vi /etc/mail.rc
```
示例配置如下：
```text
set smtp=smtps://smtp.gmail.com:465
set smtp-auth=login
set smtp-auth-user=your_email@gmail.com
set from=your_email@gmail.com
set smtp-auth-password=your_email_password
set ssl-verify=strict
```
测试邮件发送功能：
```shell
echo "Test email body" | mail -s "Test email subject" recipient@example.com
```
打开crontab：
```shell
crontab -e
```
添加一行：
```text
*/5 * * * * /ban/check_bot.sh live user1@example.com user2@example.com
```
赋予脚本执行权限：
```shell
chmod +x /ban/check_bot.sh
```

### 定时巡检

`banbot inspect` 从独立进程读取指定节点和账户的行情、策略、对账、熔断、订单、审计和日志状态。为每个目标使用专用仪表盘用户，仅授权待巡检账户，并将该用户的账户角色和 MCP 权限限制为 `read`。通过环境变量传入该用户的 JWT，在过期前轮换。远程节点填写可从浏览器访问的 HTTPS origin，本机 HTTP 使用字面回环地址。

```yaml
# inspect.yml
interval: 1m
timeout: 10s
repeat_after: 30m
order_age: 10m
disk_min_free_percent: 10
nodes:
  - id: local-paper
    origin: http://127.0.0.1:8001
    account: paper
    token_env: PAPER_INSPECT_JWT
    results_dir: /var/lib/banbot/inspect
    disk_path: /var/lib/banbot
    # silence_until: 2026-12-05T13:00:00Z
    # series: [{sid: 123, timeframe: 1m, bars: 20, lag: 1m}]
```

预先创建专用结果目录，允许巡检进程写入和同一节点的实盘服务读取（快照文件权限为 `0600`）。给该节点的实盘服务设置 `BANBOT_INSPECT_RESULTS_DIR=/var/lib/banbot/inspect` 后，在仪表盘打开「巡检结果」。远程巡检时需将每个节点的结果目录分别挂载给对应实盘服务。通过 `banbot inspect --config inspect.yml --once` 可先生成一批快照，去掉 `--once` 后持续巡检。

`disk_path` 为可选同机目录，支持 Linux 和 macOS。`series` 为可选的连续交易 K 线检查，以 SID 指定品种，`bars` 默认为 20，`lag` 默认为一个周期，为写入可见性留出宽限。订单年龄从订单意图的行情观测时间估算，长时间挂单也可能触发告警。证据不足的检查会单独显示。

需要发送告警时，为常驻模式传入 `--services-config inspect-services.yml`。该文件使用现有的 `rpc_channels` 和 `mail` 格式，支持企业微信和邮件。可用渠道的 `accounts` 限定收件范围，凭据可用 `${ENV_VAR}` 注入。告警携带来源节点、账户、快照时间和回跳链接。回跳时浏览器须已登记相同 origin 和账户。可选的 `--summary-model` 使用该文件的 `llm_models`，要求选中模型显式设置 `agent_share_trading_data: true`，只发送规则代码和计数。

重启巡检时保留 `results_dir`，同一目标由一个常驻巡检进程写入。持续异常在 `repeat_after` 到期后可以再次告警。去重状态无法读写时，巡检继续发布快照，该目标暂停本轮告警。

## 升级后的行为变化：模拟盘历史与绩效评分 {#upgrade-history-scores}

适用于从“`dry_run` 各账户共用一份订单历史、同一数据目录的所有运行共用 `strat_perfs.yml`”的版本升级的机器人。

**模拟账户的订单历史**

- 现在每个账户有自己的历史。旧历史留给其中一个账户：按名称排序、在其中有订单的第一个账户。记录不移动、不删除；其他账户仍能看到自己写在其中的订单，新订单各自保存。
- 升级前记录的权益曲线留在该账户名下，可能混有多个账户（带 `history_shared_across_accounts` 标记）。
- 改名后的账户视为新账户，历史从空开始。
- 同一机器人按账户分进程运行时：最先启动的进程接手旧历史。如果它在其中没有自己的订单（例如改过名），在写下这些订单的账户进程启动过一次之前，它仍显示旧订单；之后各账户只看自己的。

**策略绩效评分（`strat_perf`）**

- 实盘（含 dry_run）写 `<数据目录>/strat_perfs/<bot>.<env>.<account>.yml`，过长的名称会截短并以哈希结尾。该文件中没有评分的任务仍按 `strat_perfs.yml` 计算仓位；`prod` 与 `test` 启动时会在日志里列出一次这些任务。移走 `strat_perfs.yml` 后它们从 1.0 开始。
- 多账户机器人的每个账户现在各自学习。
- 机器人或账户改名后回退到 `strat_perfs.yml` 的评分；从 `test` 切到 `prod` 不带走任何评分。
- 名称含 `_` 的策略，其评分现在会保存。首次写入并再次重启后，这些任务从保存的评分开始，而不是 1.0。
- `strat_perfs.yml` 不再变化。启用 `strat_perf` 的回测和复制该文件的脚本看到的是旧评分；最新评分在 `strat_perfs/` 里。

## 多因子与截面引擎

因子/混合实时策略也默认使用 Hub，不要求另行注册名为 `verified-session` 的工厂；该名称只是自定义生产嵌入示例。缺真实执行、标准元数据、数据可见性/资金费和对账证据时明确拒绝启动。不要把 provider 注册或 YAML 校验当作真实交易所验收。

实盘移除历史 archive，预热并安装当前订阅，对账成功后接纳目标；全部 history 合成方法当前被拒绝。`InitialNAV` 不给真实账户充值。策略行为、配对注册、结果解释及限制见[多因子指南](./factor.md)和因子 API。

## 资源与控制接口的边界

entry 为本次实盘装配 Runtime、账户状态、交易所、数据源和服务；停止后等待 worker/回调退出再释放拥有的资源。嵌入调用者应使用显式依赖并遵守资源所有者的 Close/Stop/Join 合同，不能通过更换包级配置来切换正在运行的账户。

实盘 HTTP/WS 和 RPC 是控制与观察接口，使用当前会话的配置快照、账户、时钟、订单和钱包依赖；它们不拥有因子图或计算状态。开发 WebUI 使用任务工厂创建独立回测 Runtime，与实盘 ApiServer 的会话边界不同。见 Web API、RPC API 和 Runtime API。
