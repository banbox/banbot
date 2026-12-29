# 升级说明

## v1.0.15 → v1.1.0

标【不兼容】的项升级前必须处理。策略项目要 `go get github.com/banbox/banbot@v1.1.0` 后重新编译；本版本要求 banexg v1.0.6（期权数量单位依赖它）。

### 升级步骤

1. 停机器人与 `bot hub`，备份数据目录与数据库。
2. 对账本副本运行启动检查 `banbot tool check-ledger <execution 目录> --json`（见“启动检查”），并按下文处理合约乘数、OKX、资金尺度三类问题。
3. Hub 与连接它的机器人一起升级。
4. 检查 `capital_weight`、策略读取的环境变量、MCP 客户端与审批规则、信号接收端。
5. 启动。用 Web UI 时先 `bot tool install-ui`，或让 `bot web` 自动下载。

引擎数据库迁移版本与 v1.0.15 相同（最高 16），本版本没有新增迁移；账本结构版本也不变。从 v1.0.14 或更早升级时，迁移 16 在启动时执行（它把 `instrument_sid_seq` 推过全部 exsymbol id）。降级回 v1.0.15 前注意：旧版本不识别“粘性”风控冻结，任一次对账成功都会解除它。

### 不兼容变化

- 【不兼容】**线性合约合约乘数**、**OKX 衍生品账本**、**账本金额精度**：见下面各节。命中时启动失败，账本不会被改写。
- 【不兼容】**`capital_weight`**：同一账户多个时序策略时，设置了权重的取其份额、其余平分剩余部分；未写 `engine` 的权重现在同样生效，单笔金额可能随之变化。合计超过 1、已占满 1 而仍有未设置的策略（`capital_weight_sum`），或时序策略权重为 0、超出 0..1（`capital_weight_invalid`）会拒绝加载。
- 【不兼容】**策略进程的环境变量**：banbot 启动的运行与编译策略代码的子进程（工作台回测与优化、构建、沙箱脚本等）不再继承父进程环境，`HOME` 换成临时空目录。仍可见：基础变量、`BanDataDir`/`BanStratDir`/`BanScriptDir`、代理变量、配置里用 `${NAME}` 引用的变量。策略直接 `os.Getenv` 的其他变量须列入 `BanChildEnvPass`（逗号分隔）。经 netrc 或 git 配置认证的私有模块改用带凭据的 `GOPROXY`。直接运行的 `bot backtest`、`bot trade` 进程本身不受影响。
- 【不兼容】**研究端 MCP 的破坏性操作**（`apply_setup_config`、`delete_bt_reports`、删除策略文件、`run_data_maintenance`、`start_deploy`、`stop_deploy`）需要人在 Web 的 `/ai` 页批准，`confirm: true` 不再接受；stdio（`bot mcp`）下这些工具返回 `forbidden`。
- 【不兼容】**凭证校验**：请求带了错误、已吊销或未展开的 `Authorization` 时返回 `401`，不再按匿名本机客户端处理。未设密码的 Web 端口拒绝一切带 `Authorization` 的请求，反向代理自带的 Basic Auth 须在转发前去掉该头。
- 【不兼容】**配对密钥的脚本写入**：连接码得到的密钥提出脚本启用与修改时需要审批规则（动作 `script_preauth`、`script_change`），并受该规则与账户限制。
- 【不兼容】**保留前缀**：以 `agent:` 开头的 dashboard 用户名和账户名被拒绝。
- 【不兼容】**信号推送 `signal_version` 4**：`multiplier` 是一个数量单位的价值，线性加密合约恒为 1（旧版本为场所合约面值）。按 `multiplier` 换算金额的接收端须同步更新。

### 实盘与模拟盘行为变化

- **币本位（反向）合约可以实盘**（`env: prod`、`test`），`base_currency` 必须是结算币，见下节。
- **期权数量按标的币数**，合约乘数为 1，见下节。
- **账本与场所不符**（与 v1.0.15 相同）：Hub 账户照常启动但处于风控冻结，不下任何单，排查后解冻。
- **风控冻结的解除策略**：数据源或订单管理器出错引起的冻结（`factor-source-error`、`time-series-source-error`、`time-series-hub-facade-error`、`time-series-environment-end-error`）不再被例行对账解除，需重启进程或手动解冻；其他原因仍在对账一致后自动解除。冻结前提交的时序入场解冻后以 `entry_before_unfreeze` 拒绝，Hub 与机器人都升级后生效。
- **改单**：同一订单的多次止损、止盈、追踪、限价修改合并或按账户最新状态重新提交；最终无法生效时策略收到 `EvtOrderRejected`（`protection_not_applied`、`order_edit_not_applied`）。见下面“已修复的问题”。
- 持续失败的入场不再阻塞平仓、止损与撤单，过期后放弃；价格过旧时拒绝新开仓，没有当前价时不发带保护的入场。
- 托管下单租约过期后只放行减仓与保护单；手工接管见“脱离托管运行”。
- `dry_run` 多账户各有独立订单历史；`strat_perf` 评分改写到 `strat_perfs/<bot>.<env>.<account>.yml`，旧 `strat_perfs.yml` 只读回退。
- `bot init` 生成模拟盘工作区（`env: dry_run`、示例策略、随机仪表盘密码只打印一次）。仪表盘监听非回环地址且仍用模板或空密码时启动告警。

### 启动拒绝与原因码

拒绝启动时，`--error-format json` 的致命行与 `BanBotStatusFile` 状态文件带稳定的 `reason` 与 `params`（错误文本与退出码不变）：`venue_no_testnet`、`old_contract_units`、`instrument_mismatch`、`unsupported_by_ledger`、`ledger_cash_mismatch`、`ledger_position_mismatch`、`ledger_order_absent`、`money_scale_conflict`、`registration_change_refused`、`account_check_failed`、`account_check_peer_failed`、`position_mode`、`capital_floor`、`capital_exceeds_balance`、`leverage_tiers_not_loaded`、`lease_superseded`、`lease_bound`、`account_in_use`、`paper_not_flat`、`policy_cancellation_recovery_required`、`clock_skew`。字段见 [05](project/05_biz_orders_live.md)。

新增拒单码：`entry_before_unfreeze`、`protection_not_applied`、`order_edit_not_applied`。

### 配置键

没有删除或改名的键。新增：

| 键 | 说明 |
|---|---|
| `ai_advice.*` | 见“AI 功能”；省略即关闭 |
| `llm_models.*.price_in`、`price_out`、`price_cache_read`、`knowledge_cutoff`、`agent_share_strategy_source` | 费用估算、训练截止日期、是否把策略源码发给浏览器助手（默认否） |
| `llm_models.*.api_type: anthropic` | 仅结构化调用，不支持浏览器助手 |
| `api_server.mcp.call_log.*` | 实盘 MCP 调用记录，默认开启，保留 30 天 |
| `order_guard.late_fee_cap` | Gate、KuCoin 迟到手续费允许的现金差，默认 0.002 |
| `run_policy[].no_review_apply` | 该策略不接受复核改单 |
| `report_tag_names` | 回测图表的入场标签显示名 |
| `signal_push.api_url`；Telegram 渠道的 `api_url`、`dash_addr` | 自建站点时与地址成对设置 |

完整定义见 [config.yml](config.yml) 与 [config.schema.json](config.schema.json)。

### 命令行

- 新增：`tool check-ledger`、`tool new-ledger`、`tool release-lease`、`mcp setup`、`mcp status`。
- `mcp install` 增加 `--skills`；`mcp skills install`、`mcp install`、`mcp connect`、`research init`、`research install` 增加 `--lang en|cn`。
- `mcp` 各命令的 `--project-dir` 缺省值改为 `BanStratDir`，否则当前目录或可执行文件目录（须是策略项目）。

### AI 功能

均为新增或默认关闭，不配置时回测与实盘不调用模型。

- **连接客户端**：`bot mcp install --client <名> --skills --apply`、配对码 `bot mcp connect`、Claude Code 插件（`claude plugin install banbot --marketplace banbox/banbot`，版本 0.4.0）。见 bandoc `advanced/mcp.md`、`advanced/ai_connect.md`。
- **技能默认语言改为英文**：`LC_ALL`/`LC_MESSAGES`（都未设时看 `LANG` 或 macOS 界面语言）为中文时装中文版，否则英文版；旧用户可用 `--lang cn` 重新安装。
- **`ai_advice.mode`**：`off`、`replay`（回测回放录制）、`shadow`（只记录）、`paper`（约束 `dry_run` 账户的新开仓，需配置 `name`）。`prod`、`test` 账户只接受 `off`；`propose.enabled` 与 `review.apply` 在其上拒绝启动。见 bandoc `guide/ai_advice.md`。
- **审批**：配对密钥以 `agent:<密钥 id>` 提出申请，规则写 `agent:*` 或 `agent:<密钥 id>`（旧版本中配对密钥沿用创建者身份，申请总被拒绝）。AI 客户端的实盘写操作只能提出申请，由该账户管理员在 dashboard 输入自己的密码批准。真实账户另需 `api_server.mcp.allow_real_account`。

### 已修复的问题（请核对是否受影响）

- **止损修改可能丢失**（v1.0.2 至 v1.0.15，时序策略的实盘与模拟盘）：同一订单的两次修改在前一次生效前提交时，后一次被丢弃且只记一条告警，丢掉的可能是止损；先后修改止损、止盈时还可能把另一项还原为旧值。升级后核对在持订单的止损、止盈是否与预期一致。
- **`bot web` 的 `/ai` 页配对码**（v1.0.2 至 v1.0.15）：签发时读不到 MCP 地址，无法完成配对。升级后重新签发。
- 资金费按账本金额精度记账，模拟账户不再在结算后冻结。

## 升级依赖 banexg

升级前先对账本副本做启动检查；行为变化见下。以下各节同属 v1.0.15 → v1.1.0。

### 账户账本的金额精度（money_scale）

新版 banexg 改了 `Currency.Precision` 的推导（小数位数，8 或场所给出的更细值），同一币种在升级前后可能得到不同的值。账本里的金额是精确十进制，品种描述符里的 `money_scale` 只决定新计算的舍入位数，并参与描述符比较与规则版本哈希。

banbot 的规则（`execution/store/money_scale.go:ReadMoneyScales`）：

- 账本里出现过的品种沿用自己保存的 `money_scale`；同一结算币种首次出现的品种取该币种已存的最大值；账本里没有该币种时才用场所当前精度。已存金额不舍入、不改写。
- 同一品种的两条**持仓**记录（实际持仓、外部持仓、未平 lot）存有不同值时拒绝启动（登记、挂单定义与在途订单之间不一致不拒绝），按报错提示从备份恢复账本，或在场所平仓后换新账本（见下“换新账本”）。
- Hub 的机器人经 `money-scales` 路由向 Hub 取同一组值，所以 Hub 与机器人要一起升级。
- `execution.instruments` 里显式声明的 `money_scale` 仍须与账本一致（不必与场所当前精度一致）。
- Hub 尚无账本、且带凭据读到的币种精度细于机器人公开读到的精度时，注册会以 `money_scale declared X, exchange Y` 被拒绝；在该品种的 `execution.instruments` 条目里加 `money_scale: Y`（只写 `id` 与 `money_scale` 即可，其余单位仍由场所推导）。

### OKX 衍生品账本

新版 banexg 给 OKX 衍生品市场补上了 `Base`/`Quote`（`Product` 随之改变），它们参与规则版本哈希，因此升级前已有 OKX 合约登记的账本会以描述符版本不一致被拒绝启动。没有自动兼容：升级前在场所平仓，升级后用 `tool new-ledger` 换新账本。


### 换新账本（`tool new-ledger`）

账本被拒绝启动（旧合约单位、资金尺度冲突）或现金长期对不上而冻结时，停掉机器人后在运行它的机器上执行：

```
banbot tool new-ledger <数据目录> --name <机器人名> [--dry-run] [--force-with-open-positions] --json
```

`--name` 是配置里的 `name`（账户为该名或 `<名>_*`）。账户账本目录、策略进程记录（`execution/robots/*.json`）和订单库（`orders_<名>.db*`）一起移到 `<数据目录>/execution-archive/<名>-<时间>-*/`，什么都不删除；下次启动开新账本。只移走账本是不够的：进程记录里的游标会超过新账本，机器人一直降级。任一相关锁被持有（机器人在运行）时拒绝执行，不移动任何文件。账本里还有未平仓位或可能仍在场所的订单时拒绝执行（错误码 `open_positions`），逐条列出账户、品种、方向、数量与订单号，这些归档后无人管理；`--dry-run` 在 `data.unmanaged` 里列出同样内容。先在场所核对、平仓撤单或决定自行接管，再加 `--force-with-open-positions` 执行：账本不会因为你在场所手动平仓而清零，因此这种情况下也需要该参数。挂单账本里只在本地等待的软件止损与限价单不在列表中，它们随账本一起失效。名为 `<名>_x` 且有自己订单库的另一个机器人不会被移动。

### 启动检查

`banbot tool check-ledger <ledger.db 或 execution 目录> [--account 名] --json` 只读账本与公开市场数据，不启动、不写入、不取凭据，可与运行中的机器人并存。`data` 为：

```json
{"schema_version":1,"refused":true,"ledgers":[{"path":"…/ledger.db","venue_session":"binance/linear","account":"default","settlement":"USDT","env":"prod","refused":true,
  "problems":[{"code":"old_contract_units","instrument":"BTC/USDT:USDT","message":"…"}],"unchecked":[],"note":"","size_bytes":49152}]}
```

`problems[].code`：`unreadable`、`money_scale_conflict`、`old_contract_units`、`rule_version_changed`（如 OKX 衍生品）、`instrument_mismatch`、`instrument_unusable`。`unchecked` 非空（`money_scale`、`instruments`：账本旁没有 Hub 登记，或场所市场表取不到，原因见 `note`）时 `refused=false` 不代表这些项通过。有账本会被拒时退出码为 2。

`size_bytes` 是账本文件加 `-wal`。达到 1 GiB 时带 `oversized: true` 与 `tables`（占用最多的表：`name`、`bytes` 含索引、`rows`）；大小本身不导致拒绝。

过大的账本（通常是 `exec_plan`：旧版本为每个空闲节拍、每条没有可改内容的平仓命令各存一份计划）不需要手工处理：新版本打开账户时清理几秒，其余在运行中分批完成并归还空间，订单、事件、回执与记账记录不动。清理前卷上要有余量；机器人已删除的账本不会再被打开，确认交易所无遗留持仓与挂单后归档或删除其账户目录即可。不要在账户运行时手工删行或 `VACUUM`。

升级 banexg 前另用脚本对比数字：

```bash
# 账本副本：停机后复制，或 sqlite3 ledger.db ".backup copy.db"；保持每个账户一个目录
scripts/check_ledger_scales.sh /path/to/copy/execution ../banexg /path/to/report
```

参数是账本目录、要升级到的 banexg 源码目录、报告目录。脚本用 `go.mod` 的版本和给定的 banexg 各检查一遍（`entry/ledger_copy_check_test.go`），比较每个账本的余额、持仓、成本与登记校验结果；`diff.txt` 为空且每个账户 `result = "OK"` 才算通过。只读公开市场数据，不使用凭据；`dry_run` 账户会按 Hub 的方式实际启动（模拟场所），真实账户只做品种与数字检查。只有账本旁带 `host-declaration-v1.json` 的 Hub 账户会做品种校验。本机时钟须已同步（场所行情时间超前本机 1 秒以上且场所没有时钟接口时启动会失败）。

### 脱离托管运行：解除下单租约绑定

Hub 账户把实盘机器人的下单租约文件绑定到它的策略并持久化（见 [06](project/06_execution.md)「下单租约」）。没有租约启动、而账本里还留着别的运行的绑定时，启动以 `lease_bound` 失败。仍由站点托管的机器人，从站点启动即带着租约。把机器人从站点搬走、改为手工运行时：

```bash
banbot tool release-lease <数据目录> --name <机器人名> --dry-run --json   # 列出绑定
banbot tool release-lease <数据目录> --name <机器人名>                    # 解除
```

先停掉机器人和拥有该账户的 `bot hub`。任一账本锁被持有时拒绝（`robot_running`），任一绑定的租约仍有效时拒绝（`lease_valid`：原来的机器人视为还活着，先让续写租约的一方停下并等它过期），两种情况都什么都不改。只删除绑定，持仓、订单与保护单不动；每次解除向账本旁的 `lease-release.jsonl` 追加一行。解除后手工运行的进程不受任何租约约束，须确认站点上没有同一机器人还能被启动。

### 线性合约的合约乘数

banexg 对线性加密合约的数量一律用标的币，适配器自行换算张数。banbot 旧版本又把场所的合约乘数乘了一次：OKX、Gate、KuCoin、HTX、MEXC 上合约乘数不为 1 的线性合约（BTC 合约乘数小于 1，部分小币大于 1），真实账户与模拟盘的时序账本里成本、名义金额、保证金、风险额度和盈亏按该倍数出错；按资金定仓的订单实际下单量是预期的 1/乘数 倍（OKX BTC 为 100 倍，Gate BTC 为 10000 倍），`MaxNotional` 等上限用同一错误单位，拦不住。显式给 `Amount` 的订单数量正确，只有金额类数字错。反向合约的真实账本把面值当作标的币金额、成交价记为 1。

现在乘数为 1。账本里保存过按旧乘数描述的品种（记过账的，或只在 Hub 登记过、从未成交的）会让启动失败，没有自动改写：

```bash
banbot tool check-ledger /path/to/execution --json    # 只读；与启动同一套检查，problems[].code=old_contract_units 给出品种与乘数
```

1. 停机，在场所核对每个受影响品种的真实持仓、挂单与止损单（账本的金额与盈亏不可信，数量以场所为准；只有登记、从未成交的品种没有持仓可核对），手动平掉或自行接管。
2. `banbot tool new-ledger <数据目录> --name <机器人名> --force-with-open-positions`（账本仍记着已手动处理的持仓，故需该参数）：账本、进程记录与订单库一起归档（历史记录保留原值，金额需按上面的倍数解读），下次启动开新账本。只移走账本目录会让机器人一直降级。
3. 在 `execution.instruments` 里显式写过 `contract_size` 的，改为 1 或删掉单位字段。
4. 品种主表在下一次同步市场时写入乘数 1 的新版本。回测在受影响品种上的数量口径变为标的币，最小下单量与步长按场所实际值生效，结果会与旧版本不同；旧回测报告里的数量是“张数口径”。

Binance U 本位、Bybit、Bitget、BingX、Kraken、Deribit、Hyperliquid 等合约乘数为 1 的市场不受影响。

### 币本位（反向）合约

币本位合约可以在真实账户（`env: prod`、`test`）交易。账户的结算币是合约的结算币（如 `BTC`），`base_currency` 必须写这个结算币（否则 `execution_settlement_ambiguous`），`stake_amount`、`wallet_amounts` 按币计；一份配置只能交易一种结算币的反向合约。账本按张数和结算币记账，场所成交回报须带均价。下单、成交与手续费回报的处理只以离线假场所验证过，首次实盘请用小额核对账本与场所。

### 期权数量单位

banexg 的加密期权数量以标的币数计，账本按“数量 × 权利金”记账，合约乘数为 1。`TestBanexgOptionQuantityUnits`（`execution/venue/banexg_option_units_test.go`）在 banexg 改变单位时失败。
