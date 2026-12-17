---
title: "升级指南：批量转换旧策略与旧配置"
---

按步骤升级一个完整的策略项目（依赖、手工改写、测试、回测对照）见[实战：升级策略项目](./strat_project_upgrade.md)。

为 v0.9.x（或更早 bridge 形态）编写的策略与配置**不再在运行时兼容**：旧配置键在严格加载时报错，旧策略 API 不再提供。取而代之的是一条批量转换命令，把整个旧项目（Go 策略包和 yml 配置）转成能在当前版本运行的形式，并保证回测结果与旧引擎一致（见末节）。命令确定性、幂等，会打印做了什么，需要人工决定的地方只列出来、不猜测。

```bash
bot tool migrate-strategy ./myproject                    # 原地转换目录下所有 .go 与旧配置 .yml
bot tool migrate-strategy ./strats ./configs/bt.yml --out ./converted   # 转换到 ./converted，输入不动
bot tool migrate-strategy --dry-run --diff ./myproject   # 只看统一 diff，不写文件
bot tool migrate-strategy --json ./myproject             # 机器可读报告
```

`migrate` 是同一命令的别名。参数可以是目录（递归，跳过隐藏目录、`vendor`、`testdata`；目录里的 `.yml` 只在含 banbot 配置根键时才算配置，docker-compose 等文件不会被改动）或单个文件（显式给出的 `.yml` 一律按配置转换）。

| 参数 | 含义 |
| --- | --- |
| `--out DIR` | 把转换结果写到 `DIR`（保持相对路径），输入原样保留；不给则原地改写有变化的文件 |
| `--dry-run` | 不写任何文件，只报告 |
| `--diff` | 输出每个有变化文件的统一 diff（文本输出；不带 `--out` 时隐含 `--dry-run`；与 `--json` 互斥） |
| `--bt-compat auto\|never\|always` | 旧回测配置是否加 `bt_compat: v0.9`（默认 `auto`，见下） |
| `--json` | 输出带 `schema_version` 的 JSON 报告（[结构](./cli_json.md#bot-tool-migrate-strategy-json)） |

**退出码**：全部转换完成且没有需要人工处理的位置时为 `0`；有任何文件失败或留有 `manual` 位置时为 `1`（报告照常输出）；参数或路径错误为 `2`。第二次对转换结果运行不会再有任何改动。

## 报告

每个文件一项：`status` 为 `converted`（已改写，无需人工）、`converted_manual`（含需要人工处理的位置）、`unchanged`（已是当前形式）或 `failed`（无法读取、解析或写入，`error` 说明原因，其余文件照常转换）。`sites` 列出每一处需要注意的位置：策略为 `line`（原文件的行号，即转换前）与 `new_line`（转换后文件里同一处的行号，只在转换删除了该处代码时省略），配置为 `key`（键路径），另有 `severity`（`manual` 阻塞退出码，`review` 只需复核）、`rule`、`reason` 与可直接替换的 `suggest`。报告只含路径、规则 id、行号、键路径与固定说明，不含源码文本与配置值（密钥也不会出现）。

## 配置转换

规则与 `bot tool config-upgrade` 相同（单文件命令仍可用，`--out` 写入文件，`--json` 输出 YAML 与报告）：

| 旧 | 新 |
| --- | --- |
| `exchange.name`、`market_type`、`contract_type`、`extra_markets`、`stake_currency` | `markets.<标签>`（`venue`、`type`、`kind`、`quote`）与 `base_currency` |
| `exchange.<场所>.*` 参数 | `venues.<场所>.*` |
| `accounts.<账户>.<场所>.{prod,test}` | `accounts.<账户>.venue` 与并列的 `prod`/`test` |
| `env: backtest` | `env: dry_run` |
| 根或 `run_policy` 里的 `timeframes: "15m,1h"` | `run_timeframes: [15m, 1h]`（同时有 `run_timeframes` 时直接删除旧键） |
| `pair_params: {SYM: {atr:14}}`（旧模板笔误） | `{atr: 14}` |
| `low_cost_action`、`kline_source`、`bt_legacy_wallet_price`、`api_server.enforce_legacy_write_roles` 及 schema 不再声明的其他键 | 删除，原因写入报告（未知键一律出现在报告里，不会静默丢弃） |

输出必须通过与 `validate-config` 相同的严格校验，否则文件状态为 `converted_manual`。没有 `exchange.name` 或 `stake_currency` 的配置在旧版本里是叠加到基础配置上的片段，无法成为独立有效的文件，报告会说明缺什么。

**回测结果的等价预设**：含回测设置（`timerange`、`time_start`、`time_end`、`wallet_amounts`）的旧配置，转换时追加 `bt_compat: v0.9`，使转换后的回测复现旧引擎（v0.9.7）的结果：出场价不取整到 tick、旧的开仓权益口径、旧的稳定性评分、定池保留全部品种、`dateGrps` 按入场时间。报告里有一条 `notes`：**删掉这个键即得到当前的默认行为**（出场价取整到 tick、账本权益曲线、修正后的评分等），此时结果与旧引擎会有可解释的差异。已写有 `bt_compat` 或任何 `bt_legacy_*` 键的配置不会再追加；`--bt-compat never` 不追加，`always` 对所有回测配置追加。实盘配置不受影响。

## 策略转换

迁移器应用[策略 API 迁移表](./strat_api_migration.md)里的每条机械改写（从 v0.9.6 串联）：字面量拆成 `Spec`/`Handlers`、`Enter`/`Exit` 选项、facet 方法、`StratJob` 字段、`OnPairInfos`/`WsSubs` 改 `OnDataSubs`、`OnWs*` 并入 `OnData` 的角色、`env.Data` 改 `sync.Map` 调用、批量权重键改 sid、`orm.GetExSymbolCur` 内联、`orm.ExSymbol` 改 `orm.Instrument` 等。它在语法位置上编辑源码文本，所以注释和排版保留，结果经 gofmt 格式化、自动修正 import，且幂等。

需要人工处理的位置（`manual:` 行，如没有等价 API 的 `exg.Default`、对 `s.MaxOpenLong` 的写入、遍历 `s.Entrys`，以及需要判断语义的 `OnInfoBar`/动态构造的请求结构体）以 `文件:行号`、规则、原因和建议的替换形式打印；稳定 import 集合之外的名字以规则 `outside-stable-set` 报告。迁移器只读语法：通过声明识别策略 job（`*strat.StratJob` 参数、结构体字段、对 job 集合的 range），因此保存在无类型变量里的 job，以及对 job 切片下标取值后直接读取的成员（如 `jobs[0].IsWarmUp`）不会被改写，也不会列入报告；这类位置由编译错误指出。先提交或备份源码并审阅 diff，然后针对当前 banbot 编译。

在 77 个真实旧策略样本上，转换后能直接编译的是 53 个。其余 24 个中 17 个是样本自身的缺陷：把原文件放进 v0.6.0、v0.7.0、v0.8.0、v0.9.0、v0.9.7 各版引擎源码树逐个 `go vet`，它们在每一版都不能编译（截断、缺 import、未定义的辅助函数、重复 import、未使用的变量、缺 return、`TradeStrat` 字面量里的 `More`、策略配置上不存在的 `RunTimeFrames`；v0.5.0 及更早的版本在今天的依赖下无法构建，那几个按 API 比对：`OnData` 在 v0.3 没有、v0.4 起是两个参数），不计入分母；其余 7 个含上面所列、需要人工决定的位置（tl10、tl13、tl19、tl21、tl30、tl34、tl36），每处都有 `file:line` 和建议。可转换的原文件共 60 个，转换后可编译 53 个（88%）。

## 校验转换结果

```bash
bot tool validate-config --no-default --config converted/bt.yml --skip-strategy-names --json
bot tool compare-orders old_report_dir new_report_dir [--explained explained.json]   # 逐单比较，0 相同 / 1 有差异
```

`compare-orders` 以 `品种|入场时间|方向|入场标签#序号` 为键逐单比较两个回测输出（`orders.csv`，并比较 `detail.json` 的总利润、最大回撤与订单数）：出场时间/标签、周期、策略必须相同，价格与数量相对误差 1e-9，金额绝对误差 2e-6；已记录的已知差异写入 `--explained` 文件，未用到的条目会被报告。

## 转换后与旧引擎的等价性

用旧引擎 v0.9.7（`git archive v0.9.7` 编译）和转换后的新版本，在同一份真实币安 USDT 永续行情（BTC、ETH、SOL，2024-02-05 至 2024-03-15，15m 主周期，同一份市场快照）上各跑一遍；新版本运行的是 `tool migrate-strategy` 转换出的策略与配置（含 `bt_compat: v0.9`）。逐单比较（品种、入场时间、方向、标签、出场时间与标签、价格、数量、费用、利润）：

| 策略 | 风格 | 订单数 旧/新 | 总利润 旧 | 总利润 新 | 最大回撤% 旧 | 最大回撤% 新 | 逐单差异 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| demo | 单周期 SMA 交叉 | 745/745 | -167.3381 | -167.3378 | 0.20447 | 0.20447 | 3 个字段（已解释，见下） |
| demo_er | 效率比过滤 | 196/196 | 85.0016 | 85.0016 | 0.03469 | 0.03469 | 0 |
| demo2 | 多周期（1h 信息周期） | 186/186 | 28.8802 | 28.8802 | 0.03136 | 0.03136 | 0 |
| trail_stop | 追踪止损 | 21/21 | 268.0759 | 268.0759 | 0.07130 | 0.07130 | 0 |
| stoploss | 入场止损 + 逐 bar 改止损（1m 信息） | 5610/5610 | -3945.6263 | -3945.6263 | 0.09856 | 0.09856 | 0 |
| takeprofit | 入场止盈（1m 信息） | 5610/5610 | 14689.0342 | 14689.0342 | 0.07124 | 0.08634 | 1 个字段（已解释，见下） |
| draw_down | 自定义回撤出场 | 8/8 | 370.0380 | 370.0380 | 0.09938 | 0.09938 | 0 |
| exit_check | OnCheckExit 自定义出场 | 133/133 | -68.3809 | -68.3809 | 0.10174 | 0.10174 | 0 |
| batch_rank | OnBatchJobs 批量排序 | 434/434 | 105.5451 | 105.5451 | 0.05729 | 0.05729 | 0 |
| dca | 分批加仓 | 15/15 | 986.2606 | 986.2606 | 0.32613 | 0.32613 | 0 |
| sl_tp | ATR 止损止盈 + 保本移动 | 600/600 | -89.1258 | -89.1255 | 0.13097 | 0.13061 | 3 个字段（已解释，见下） |
| demo_roll | 滚动品种池（成交量排序 + 屏蔽，cron 轮换） | 496/496 | -76.6651 | -76.6648 | 0.09370 | 0.09370 | 3 个字段（已解释，见下） |

每个用例的全部订单都能一一对应：入场与出场时间、出场标签、数量逐位相同；价格相对误差不超过 1e-9，金额不超过 1e-8（报告文件只有 8 位小数）。已知且已解释的差异：

- `demo`、`sl_tp`、`demo_roll` 各有一单（BTC 2024-02-21 14:15:15 空头入场）入场价正好落在半个 tick 上（51139.75）：旧引擎取整为 51139.7，新规则集四舍五入为 51139.8，由此带来 `entPrice`、`entCost`、`profit` 的 0.1 tick 差异（利润差 0.0003 USDT），不影响其他订单。
- `takeprofit` 是病态策略（给多单设置低于现价的止盈，5610 单、最多同时 481 单未平）：订单与总利润完全一致，每根 bar 的权益曲线略有不同，最大回撤 0.0712% 对 0.0863%（不超过钱包 5,000,000 的约 0.02%）；原因已定位：权益曲线 = 不含未实现盈亏的钱包余额 + 持仓订单的 `Profit`，各单 `Profit` 两边逐位一致，差别只在钱包余额项。一天的复现（2024-02-05）中，`real` 曲线在 05:00 的采样点首次分叉（−0.71，约为同一时刻开出的 6 单入场手续费的 1.25 倍），此时持仓订单的浮盈合计 +22.98；旧钱包先用未实现盈亏（`UsedUPol`）充当保证金、保证金每根 bar 重算，新账本按标记价精确计保证金，见[回测](./backtest.md)的“可用资金”口径差异。关掉旧引擎里 `UsedUPol` 分支后旧曲线与新曲线的差反而扩大到 9.8，说明该分支在此处生效。同样 5610 单的 `stoploss` 回撤一致（0.09856），`sl_tp` 在夹具窗口上有同类的 0.0513 对 0.0524、真实窗口 0.13097 对 0.13061。这是已知的无开关差异，不属于 `bt_compat` 要复现的行为（复现它等于复刻旧钱包内部状态）；订单、利润不受影响。

**钱包吃紧时的差异**：上表的钱包都不会被占满。钱包可用资金被耗尽时，新旧引擎对“还能开多大”的判断不同（旧钱包的 `Available` 与新账本的 `FreeFunds` 口径不同，见 [回测](./backtest.md)），因资金缩量的订单数与缩量后的数量会不同：在 10,000 USDT 钱包上让资金耗尽的 `stoploss`/`takeprofit` 订单数相差约 1%–3%（3307 对 3288、2586 对 2498）。

**不带 `bt_compat`**（删除预设后）：出场价取整到 tick，出场价、出场手续费和利润与旧引擎逐单不同，但订单本身（入场时间、方向、数量、标签）不变。`scripts/migrate_equiv/run.sh nocompat` 对三个用例做了逐单对照（同一份行情与旧结果，新引擎只是少了 `bt_compat`）：

| 用例 | 订单数（旧/新） | 订单只在一侧 | 全部字段一致的订单 | 总利润（旧 → 新） | 最大回撤 %（旧 → 新） | 不一致的字段（订单数） |
| --- | --- | --- | --- | --- | --- | --- |
| demo | 745/745 | 0 | 2 | -167.3381 → -167.3992 | 0.20447 → 0.20453 | exitPrice 743、profit 740、exitGot 625、exitFee 137 |
| trail_stop | 21/21 | 0 | 2 | 268.0759 → 268.0837 | 0.07130 → 0.07130 | exitPrice 19、profit 19、exitGot 15、exitFee 5 |
| sl_tp | 600/600 | 0 | 126 | -89.1258 → -89.1022 | 0.13097 → 0.13078 | exitPrice 473、profit 474、exitGot 403、exitFee 101 |

总利润相差 0.061 USDT（demo）和 0.024 USDT（sl_tp）；不一致集中在出场价被取整的订单上。

回归与复现：CI 里不需要旧二进制——`strat/migrate/testdata/equiv` 固定了旧策略、转换结果、夹具行情和旧引擎写出的 `orders.csv`/`detail.json`，`strat/migrate/equiv` 包的 `TestMigrateEquivalence` 把转换后的策略跑一遍并逐单比较（TimescaleDB 跑全部 9 个用例，QuestDB 跑 2 个用例覆盖存储读取路径，约 25 秒），`cli/tool` 的 `TestMigrateEquivalenceProjectGolden` 保证转换结果不漂移。含真实旧二进制的全量对照见 `scripts/migrate_equiv/run.sh`（上表由它生成），用 `scripts/migrate_equiv/golden.sh` 可重新生成旧引擎的黄金结果。
