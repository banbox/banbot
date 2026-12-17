---
title: "Go API 参考"
---

编写策略先读 [strat](strat.md)；扩展数据读 [orm](orm.md) 和 [data](data.md)；截面组合与配对策略读 [factor](factor.md)。一般用户通过 YAML 和命令行使用系统，无需自行组装 Runtime。

## 按用途查找

| 包 | 用途 |
| --- | --- |
| [strat](strat.md) | 策略、StratJob、数据回调与开平仓意图 |
| [orm](orm.md) | DataSeries、任意时序字段、证券主表（Instrument/Catalog）、存储、订单模型与只读模型（readmodel） |
| [data](data.md) | 数据源、订阅、历史回放与实时接入 |
| [factor](factor.md) | 因子图、表达式、组合、研究与运行器 |
| [biz](biz.md) | 订单管理器、钱包和交易事件处理 |
| [goods](goods.md) | 品种筛选过滤器与刷新 |
| [exg](exg.md) | exg/market（Markets/MarketCtx/Venue）、exg/venue（banexg 能力访问）、exg/calendarsync、exg/rulemap |
| [btime](btime.md) | 模拟/实盘时钟与时间转换 |
| [config](config.md) | YAML、Spec、配置快照与路径解析 |
| [runtime](runtime.md) | Process/Runtime 生命周期与依赖注入 |
| [core](core.md) | 运行状态、常量和超参数类型 |
| [marketstate](marketstate.md) | 按 sid 的市场价格、采集进度与调度器 |
| [opt](opt.md) | 回测、优化、滚动回放与报告 |
| [live](live.md) | 实盘外壳（`runtime.LiveShell`）、维护定时任务与远程控制边界 |
| [notify/channel](rpc.md) | 任务通知会话、渠道与消息模板 |
| [web](web.md) | 开发服务、实时监控与认证 |
| [entry](entry.md) | 命令扩展、引擎分派和资源装配 |
| [utils](utils.md) | 原 `utils` 拆出的工具包：fsx、stats、textx、colls、sysx、cliui、banio、sched、notify、calendar |

## 稳定 import 集合 {#stable}

只有稳定 import 集合承诺兼容：策略项目只应导入其中的包和符号。定义在 `internal/sdkset`，导出面由 `internal/archtest` 固定；`banbot tool sdk-imports --json` 输出机器可读清单（[格式](../guide/cli_json.md#bot-tool-sdk-imports-json)），各包的放行范围与宿主检查见[自定义策略](../guide/strat_custom.md#sdk_imports)。

| 导入路径 | 模式 | 说明 |
| --- | --- | --- |
| `github.com/banbox/banbot/strat` | 符号 | [strat](strat.md)；引擎装配入口（`internal/sdkset.EngineOnly`）除外 |
| `github.com/banbox/banbot/strat/kit` | 整包 | [strat](strat.md) |
| `github.com/banbox/banbot/config` | 符号 | 仅 `RunPolicyConfig`，见 [config](config.md#params) |
| `github.com/banbox/banbot/core` | 符号 | `PNorm`、`PNormF`、`PUniform`、`Param`，常量 `OdDirt*`、`OrderType*`、`AmtDust`，函数 `IsLimitOrder`、`SplitSymbol`，见 [core](core.md) |
| `github.com/banbox/banbot/orm`、`orm/ormo`、`orm/fin`、`orm/catalog` | 符号 | 数据模型，见 [orm](orm.md) |
| `github.com/banbox/banbot/factor/core`、`factor/stat`、`factor/strategies/statarb` | 整包 | [factor](factor.md) |
| `github.com/banbox/banbot/factor/runner`、`factor/research`、`factor/portfolio` | 符号 | [factor](factor.md) |
| `github.com/banbox/banbot/market/calendar` | 符号 | 时段与日历辅助，见 [utils](utils.md) |
| `github.com/banbox/banbot/cli` | 符号 | 仅 `RunCmd`，见 [entry](entry.md) |
| `github.com/banbox/banta`、`github.com/banbox/banta/tav` | 模块 | 技术指标库 |
| `gonum.org/v1/gonum/floats`、`gonum.org/v1/gonum/floats/scalar`、`gonum.org/v1/gonum/mat`、`gonum.org/v1/gonum/mathext`、`gonum.org/v1/gonum/stat`、`gonum.org/v1/gonum/stat/distuv` | 模块 | 数值计算；gonum 的其他子包不在集合内 |
| `gonum.org/v1/gonum/optimize` | 符号 | 优化器及其类型与常量；`Printer`、`NewPrinter` 不在其中 |
| `github.com/banbox/banexg`、`github.com/banbox/banexg/errs`、`github.com/banbox/banexg/log`、`go.uber.org/zap` | 符号 | 行情与订单词汇、`*errs.Error`、日志及其字段 |

模式含义：「整包」是包的全部导出名稳定；「符号」是只有清单列出的顶层名及其方法稳定；「模块」是另一个模块的包，版本由 `go.mod` 固定。

其余页面（`biz`、`data`、`runtime`、`opt`、`live`、`web`、`strat/engine`、`orm` 的存储与目录子包等）以及上述包中未列入清单的符号，是引擎与嵌入宿主使用的 API，不承诺兼容。宿主常用的入口：

| 入口 | 页面 |
| --- | --- |
| `orm/readmodel`：无 Runtime 的只读目录、K 线、覆盖与参考数据读取 | [orm](orm.md#readmodel) |
| `config.EnvPolicy` 与各解析函数、`config.RedactConfigText` | [config](config.md#embedding) |
| `factor/expr` 的 `Compile`、`Diagnose` | [factor](factor.md#register) |
| `opt/metrics` 的 `MeasuresByReturns` | [opt](opt.md) |
| `market/rule` 的 `RejectCodes()` | [strat](strat.md#facts) |

## 嵌入与兼容接口

每次回测、实盘或优化任务有自己的 `runtime.Runtime`，持有配置快照、时钟、一组市场（配置 `markets`）及其品种、策略、订单、钱包、订阅及通知。嵌入多个任务时，通过构造参数、receiver 或 Runtime 构造的 `BizDeps()`/`DataDeps()` 依赖（共享同一个 `rtenv.Env`）传入依赖；`context.Context` 用于取消和 deadline。

任务状态（市场、品种、价格、订单、策略、配置快照、时钟）只能经显式传入的 Runtime 依赖访问，没有可用来查找“当前任务”的包级函数；包级只保留进程级内容：只读常量表和各注册表（策略、因子定义等）；没有包级配置、默认存储、运行模式或模拟时钟。策略回调使用 `StratJob` 及其策略绑定的依赖。外部存储、场所会话或共享账户的释放必须遵循创建方的生命周期。

`execution` 负责共享账户、逻辑持仓归属、预算、净额执行与恢复。用户侧配置和操作步骤见[实时交易](../guide/live_trading.md)与[因子指南](../guide/factor.md)；不要通过直接调用交易所写接口绕过账户执行流程。

接口签名以策略项目引用的 Banbot 版本为准。升级后重新编译，遇到不匹配时先核对依赖版本，再检查相应 API 页面。
