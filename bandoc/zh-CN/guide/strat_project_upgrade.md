---
title: "实战：把 v0.9.x 策略项目升级到 v1.0"
---

本页按顺序走完一个真实旧策略项目的升级过程：从 `go.mod` 到回测对照。各步骤的规则表见[策略 API 迁移](./strat_api_migration.md)，命令参数见[升级指南](./upgrade_guide.md)，配置与数据库的变化见[从 v0.9.x 升级](./upgrade_0_4.md)。

示例项目是 banstrats（v0.9.7，约 105 个文件：`ma/`、`grid/`、`idea/`、`tmp/`、`rpc_ai/`、`adv/` 与 `examples/` 下的因子、统计套利、自定义数据源策略）。机械迁移一次改写了约 45 个文件，剩下 592 处 `manual` 位置（其中 551 处是“超出稳定 SDK 集合”的名字，多数仍能编译）；经过下面的手工步骤，全部包通过 `go build`、`go vet`、`go test`，时序策略完成了回测。你的项目的比例取决于用了多少已删除或搬迁的包。

## 0. 准备

1. 在版本控制里新建分支，保证每一步改动可审查、可回退。
2. 记下旧版本（`go.mod` 里的 `github.com/banbox/banbot`）。从 v0.9.6 起的各步骤已合并在迁移器里，更早的版本先升到 v0.9.6 再继续。
3. 取得目标版本的 `bot`（`go install github.com/banbox/banbot@v1.0.3` 得到 `banbot` 可执行文件，或自行编译）。迁移器是它的子命令，不需要数据库或网络。
4. 如果项目有旧版本的回测结果，**不要拿库里存的旧结果当基线**（可能混有多个引擎版本）。在升级前用旧版本二进制、同一份配置和数据重跑一遍作为基线，见第 7 步。

## 1. 预览迁移

```bash
bot tool migrate-strategy ./myproject --dry-run --diff     # 只看 diff，不写文件
bot tool migrate-strategy ./myproject --dry-run --json > report.json
```

报告里每个文件有 `status`、改写数 `applied` 和 `sites`。`severity` 为 `manual` 的位置是迁移器无法机械改写的，`review` 是已改写但语义有变化的。按规则汇总可以先估计工作量：

```bash
python3 -c "import json,collections as c;r=json.load(open('report.json'))['data'];print(r['summary']);print(c.Counter(s['rule'] for f in r['files'] for s in f.get('sites',[])).most_common())"
```

使用 MCP 的研究环境，也可以对单个文件调用只读工具 `migrate_strategy_source`（返回迁移后的 `source`、原文件 `digest` 和三类清单，不写盘），确认后用该 `digest` 调 `save_strategy_source`；工作流见 `banbot-migrate-strategy` skill。

## 2. 应用迁移

```bash
bot tool migrate-strategy ./myproject            # 原地改写；加 --out DIR 则保留输入
git diff --stat
```

命令只做语法层面的改写，不做类型检查，有 `manual` 位置时退出码为 `1`，这是正常的。改写同时覆盖旧配置 `.yml`（规则同 `tool config-upgrade`），旧回测配置会追加 `bt_compat: v0.9`，见第 7 步。

## 3. 升级依赖并编译

```bash
go get github.com/banbox/banbot@v1.0.3 github.com/banbox/banexg@v1.0.1   # banexg 取 banbot 所需版本
go mod tidy
go build ./... 2>&1 | grep -v '^#'
go vet ./...        # 同时检查测试代码
```

编译错误就是剩余的工作清单。开发期间可以临时加 `replace github.com/banbox/banbot => ../banbot` 对着本地源码修；提交前去掉，直接使用已发布的版本。

`go build` 先停在 “no required module provides package” 说明导入了已删除的包，见第 4 步表。可以按包分开处理：`go list -e ./...` 逐个 `go build`，先修能独立编译的，再处理依赖已删除包的。

## 4. 手工改写对照

迁移器会在报告里列出这些位置（`manual`，规则 `outside-stable-set` 等），但不改写。下表是升级 banstrats 时实际用到的替换。

**品种与市场**

| 旧 | 新 |
| --- | --- |
| `orm.ExSymbol`（`Exchange`、`Market`） | `orm.Instrument`（`Scope`、`Kind`；永续 `orm.KindPerp`，现货 `orm.KindSpot`） |
| `s.Symbol` / `.ExSymbol` | `s.Ins` |
| `exg.*`、`core.MinStakeAmount` | `s.Facts().Rules()`（价位、数量步长、最小名义额）；策略不能访问交易所 |
| `orm.GetExSymbolCur(sym)` | `s.Feeds().Ref(sym, "").Ins` |
| `strat.Envs[sym+"_"+tf]` | `s.Feeds().Env(sym, tf)`，在 Info 回调里直接用事件的 `Env` |

**工具函数**（`utils` 包已拆散，策略不应依赖拆出的包）

| 旧 | 新 |
| --- | --- |
| `btime.ToDateStr(ms, core.DefaultDateFmt)` | `time.UnixMilli(ms).UTC().Format("2006-01-02 15:04:05")` |
| `colls.KeysOfMap(m)` | `slices.Collect(maps.Keys(m))` |
| `utils.OpenBrowser(url)` | `cliui.OpenBrowser(url)` |
| `btime.SessionUSCash.Contains(ms)` | `calendar.InUTCWindow(ms, 810, 1200)`（参数是 UTC 分钟；换算旧时段） |
| `s.Strat.UpdatePairs(strat.PairUpdateReq{...})` | `engine.UpdatePairs(s.Strat, engine.PairUpdateReq{...})` |

**自定义数据源**

| 旧 | 新 |
| --- | --- |
| `data.RegisterFuncDataSource(info, fetch, sub)` 并读取全局 `exg.Default` | `source.RegisterDataSourceFactory(name, func() source.DataSource {...})`；需要交易所时实现 `BindEnv`，用 `env.DataVenue(ins)` 取得 |
| `banexg/binance` | `banexg/exchanges/binance` |
| `data.{NormalizeDataSub,DataSink,DataSource}` | `source.*` |
| `orm.NewKLineSeriesInfo`、`orm.NewKLineSeriesStore(info)` | `series.NewKLineSeriesInfo`、`series.NewKLineSeriesStoreWithStorage(info, storage)` |

数据仍以 `DataSeries.Values map[string]any` 传递，自定义列和 NULL 语义不变，不要改成固定字段。

**因子与统计套利**

旧的 `factor` 包拆成多个包：

| 旧 | 新 |
| --- | --- |
| `factor.{Field,Return,EMA,ZScore,Lag,Node,Plan,...}` | `fcore.*`（`banbot/factor/core`） |
| `factor.{PortfolioSpec,HoldingRule,TransitionRule,...}` | `fportfolio.*`（`factor/portfolio`） |
| `factor.{RollingUniverseConfig,...}` | `finputs.*`（`factor/inputs`） |
| `factor.{VersionStore,...}` | `fstore.*`（`factor/store`） |
| `factor.CryptoSector(s)` | `sector.Crypto(s)`（`data/sector`） |
| `runner.{Pair,PairsSpec,BasketDef,...}` | `statarb.*`（`factor/strategies/statarb`） |
| `runner.RegisterPairs(name, f)` | `statarb.RegisterPairs(runner.Default(), name, f)`（`RegisterRollingPairs` 等同） |
| `statistics.BandConfig` | `stat.BandConfig`（`factor/stat`） |
| `runner.Config{Definition: d, InitialNAV: n}` | `runner.Config{DecisionConfig: runner.DecisionConfig{Definition: d}, AccountConfig: runner.AccountConfig{InitialNAV: n}}`；字段分到 `DecisionConfig`、`AccountConfig`、`OutputConfig`、`InputConfig`。组合字面量里不能直接写被提升的字段（Go 1.26 报错），访问 `c.Definition` 不受影响 |
| `config.LoadRunSpec(&CmdArgs{...}, false)` | `config.LoadSpec(&config.LoadOptions{...}, false)`，返回 `*config.Spec` |
| `ParseUnifiedYAML(raw, path)` | `spec, err := config.ParseSpec(raw, path, config.EnvDisabled()); u := spec.View()` |
| `spec.Config()`、`u.RunPolicy`、`u.Root.Pairs` | `spec.View()`、`u.Policies`、`u.Pairs` |
| `runner.Config{Chunks: ..., ArtifactPath: ...}`（模块外使用） | 宿主独有；改用 `InputConfig.HistoricalInput` 加 `RunFinished` 钩子，或直接走 `bot backtest` |

因子配置里的小数类型 `decimal.Decimal` 换成 `dnum.Dec`（`execution/dnum`）。

**入口与命令**

| 旧 | 新 |
| --- | --- |
| `entry.RunCmd()` | `cli.RunCmd()`（`banbot/cli`） |
| 包里用 `init()` 调 `entry.AddGroup` / `AddCommandFactory` 注册命令 | 包提供 `Register(app *cli.App)`，`main` 里 `app := cli.NewApp(); pkg.Register(app); app.RunCmd()` |
| `config.CmdArgs` | `cmdkit.Common`（命令行参数） |
| 旧的单横线参数（`-timerange=`） | 双横线 `--timerange=` |
| `biz.RegisterFeaGenerator(task, fn)`（全局） | `(*feaserver.DataServer).RegisterFeaGenerator`，需要显式的服务实例；gRPC 类型 `biz.NumArr`、`SubReq`、`AInferClient` 等改用 `data/feaserver` |

**没有替代的功能**（报告里如实写明，不要伪造）：`banbot/llm`（已移除）、`utils.CalcEnvsCorr`（可在本地用 gonum 实现）、`opt.Chart`（可复制一个本地图表结构）。

## 5. 测试代码

直接用结构体字面量构造 `StratJob` 的旧测试需要改写。参考 `strat/examples/examples_test.go`，用引擎测试状态绑定：

| 旧 | 新 |
| --- | --- |
| `&strat.StratJob{Symbol: ..., CloseLong: true}` | 用 `engine.NewStateWithEnv(...)` 创建状态后绑定 job；字段名 `Symbol:` 改 `Ins:`，删除 `CloseLong/CloseShort/MaxOpen*` |
| `job.IsWarmUp = x` | `engine.Of(job).SetWarmUp(x)`；读取为 `job.IsWarmUp()` |
| `job.SetData(x)` | `engine.Of(job).Eng().SetData(x)` |
| `stgy.OnData(job, strat.DataEvent{...})` | 传指针 `&strat.DataEvent{...}` |
| `len(job.Entrys)`、`job.Entrys[0].Tag` | `engine.Of(job).ExecutionSnapshot().Entrys[0].Tag`，待成交入场用 `job.Orders().PendingEntries()` |
| `job.LongOrders = x` | `engine.Of(job).Eng().SetProjectedOrders(x, nil)` |
| `config.StakeAmount = n` 等全局量 | 传入 `config.Config{StakeAmount: n}` 构造状态 |
| `job.OnWsTrades/OnWsDepth/OnWsKline` | `engine.Of(job).OnWsTrades/OnWsDepth/OnWsSeries` |
| 断言 `stgy.OnBar == nil && stgy.OnInfoBar == nil` | `OnInfoBar` 已并入 `OnData`，去掉该条件 |
| `strat.New(&config.RunPolicyConfig{Name: n})` | `factory, ok := strat.GetStrategyFactory(n)`，再 `factory(&config.RunPolicyConfig{Name: n})` |

被删除的策略（如 `llm_run`）要同步删掉注册表里的名字和引用它的测试。

## 6. 配置校验

```bash
bot tool validate-config --for config --config new.yml
bot tool validate-config --for backtest --config new.yml --skip-strategy-names   # 二进制里没有编译该策略时加后一个参数
```

- 叠加层配置（只含 `run_policy` 等片段）单独校验会报 `markets_required`、`base_currency_required`，这是预期的；叠到提供 `markets` 与 `base_currency` 的底层配置上再校验。
- 迁移出的 `markets` 必须有 `venue`；旧配置没有的话，转换器会生成一个无效的市场，需要手工补 `venue` 与 `quote`。
- 配置里不再接受 `time_range`，写作 `timerange`。
- 策略名与参数名不要改，以免现有配置失效。

## 7. 回测验证

目标是证明**迁移没有改变策略行为**，不是证明策略赚钱。

1. **同数据同配置跑两遍**。旧版本用升级前的二进制、旧配置；新版本用迁移后的二进制与转换出的配置。短窗口（例如 3 个月，主周期 1h）足够。
2. **保留 `bt_compat: v0.9`**。转换器给旧回测配置追加了它，使新引擎复现旧版出场价不取整、旧权益口径等；对照通过后可以删掉它，改用当前默认行为（此时结果出现可解释的差异，见下）。
3. **用本机已有数据**：先 `tool bars` 或回测预检确认覆盖，再在 `bot backtest` 加 `--net-off`。数据不全时不要隐式下载。
4. **逐单比较**：订单数，前后几笔的时间、方向、标签、价格。订单数和入场序列一致说明信号迁移正确；之后再看利润。
5. 差异的排查顺序：先比信号，再比成交。下面是已知的预期差异，其余的差异要当作迁移错误处理。

| 现象 | 原因 |
| --- | --- |
| 出场价由小数变为整 tick | 当前默认出场价取整到 tick（`bt_compat: v0.9` 保留旧行为） |
| 下单量变成最小步长的整数倍；低于最小名义额的下单被跳过 | v1 按品种规则（数量步长、最小名义额）约束订单。小资金下单可能整个品种被跳过 |
| 资金不足的入场被拒 | v1 使用全仓可用资金模型，v0.9.7 允许钱包透支 |
| 资金费用不同 | v1 按每个结算点的标记名义额计费；回测要有资金费数据，否则为 0 |
| 入场时间等于成交时间 | v1 的 `entAt` 取成交时间 |
| 使用随机数且没有固定种子的策略，两次运行结果不同 | 与引擎无关；固定种子后再比较 |

## 8. 常见问题

- **`go build` 提示 `promoted field ... requires go1.27`**：组合字面量里用了被提升的字段，写出完整的嵌套结构（第 4 步因子表）。
- **旧命令不再出现**：包里 `init()` 注册命令的方式已移除，改成 `Register(app)`（第 4 步入口表）。
- **启动卡住或回测一直重试**：联网启动会拉取市场表；交易所限流或被封禁时会不断重试，会延长封禁。离线时加 `--net-off`，并保证库内品种已有规则事实（`banbot instrument import-rules`）。
- **`facts_pending`/`FactsMissing`**：品种只有身份没有价位、步长、最小名义额；先联网同步一次或导入规则。
- **单个品种被静默丢弃**：`stake_amount` 低于该品种最小名义额时，品种不会进入任务（日志里有 `pairs and tfScores are required`）。提高下单金额。
- **只配了一个市场的 `pairs`**：配置了多个市场却只给一个写 `pairs` 会报错，给每个市场写 `pairs` 或 `universe`，或拆成多份配置。

## 9. 检查清单

- [ ] 在新分支上操作，迁移与手工修改分开提交
- [ ] `go build ./...`、`go vet ./...`、`go test ./...` 全部通过
- [ ] `bot tool migrate-strategy ./myproject --dry-run --json` 再跑一次，`manual` 位置只剩已确认可以保留的
- [ ] 配置通过 `tool validate-config`
- [ ] 同数据同配置下，旧引擎与新引擎的订单数和入场序列一致；差异均能对应第 7 步表中的原因
- [ ] 已删除功能（如 `llm`）在项目文档和注册表里同步删除，没有以“已迁移”之名保留空壳
- [ ] 提交前去掉本地 `replace`，使用已发布的 `banbot` 版本
