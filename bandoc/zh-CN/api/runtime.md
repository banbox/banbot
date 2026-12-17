---
title: "runtime 包"
---

runtime 负责组装任务状态和资源借用。Context 只传播取消、deadline 与 I/O；具体状态经字段、receiver 和 RuntimeDeps 传递，不通过 Context.Value 查服务。

本页属于宿主/引擎 API，不在[策略稳定 import 集合](../guide/strat_custom.md#sdk_imports)内，签名可能随版本调整；策略代码只依赖稳定集合。

## Process 与 Runtime

Process 拥有账户 registry/共享账户服务、Runtime 构造与关闭协调、scheduler claim，以及按存储身份共享的 SID allocator/registry。一个 Process 可创建多个 Runtime，物理账户发送权由 owner 控制；不把多个 Runtime 视作无条件可并行共享可变外部服务。

Runtime 内嵌一个构造后只读的 `*rtenv.Env`（Core、Clock、Config 只读快照、Symbols、Storage、Markets），并拥有 Market、Batch、Strategies、Orders、Trading、Catalog、Notifications 和可选 FactorState。Accounts 是 `*rtenv.AccountBook`：账户配置只读，按百分比计算的开单额（stake_pct）由账本自己的锁保护。Storage 与 Markets（各场所会话）是外部依赖，Runtime 字段不是关闭权声明。

## 构造与依赖投影

- NewProcess() *Process 创建进程协调 owner。
- (*Process).NewRuntime(opts Options) (*Runtime, error) 创建任务；构造失败释放本次取得的资源和 claims。
- Runtime.BizDeps() 返回 *biz.RuntimeDeps；Runtime.DataDeps() 返回 *data.RuntimeDeps；二者内嵌同一个 `*rtenv.Env`，没有互相投影。给交易器、数据提供者和钱包使用同一任务的依赖；goods.FilterContext 是另一个显式结构，不能把 BizDeps 直接当作过滤器入参。
- 因子配置安装使用 runner.CloneConfig；共享 Plan/ComputationGroup 与回调等保持借用身份，配置容器独立复制。

`Options.Markets *market.Markets` 是任务的市场（由根 `markets` 经 `market.NewMarkets` 创建，或用 `market.MarketsOf(exchanges...)` 包装已有的场所会话；nil 表示不绑定场所的任务），`Runtime.Markets` 保存它。场所会话由调用方创建，可在使用它的市场之间共享，所有权留在调用方。`Runtime.SyncMarkets(ctx) ([]*catalog.MarketSyncReport, *errs.Error)` 同步各市场的证券主表并解析配置中的品种名；`Runtime.MarketOf(ins) *market.MarketCtx` 返回品种所在的市场。`Runtime` 另提供 `Context()`、`Done() <-chan struct{}` 和 `Scheduler() sched.Scheduler`（等价于 `Runtime.Cron`）。`(*Process).BorrowAccount(key ledger.AccountKey, opts account.SharedExecutionOptions)` 借用共享账户，借用者释放不会关闭物理账户。

`(*Runtime).Fork(ForkOptions{Config, StartAt, Logger, AdmissionPairs, Context}) (*Runtime, error)` 为不同配置的回测或数据运行派生独立 Runtime：场所会话与市场、存储、SID 分配器和已同步的品种目录由基础 Runtime 共享（fork 不关闭它们），核心状态、时钟、配置快照、价格/策略/订单状态、钱包与账本、调度器和数据源各自新建；只能 fork 没有本地账户所有者、Hub 桥或栅栏发送器的普通 Runtime，fork 的 `Shutdown` 由调用方负责，基础 Runtime 必须比 fork 存活更久。

嵌入程序优先复用 entry 的标准命令装配；手工构造必须提供一致的 config、clock、symbols、storage、markets、callback owner 和账户配置，不得缺字段后回退查 globals。

## 嵌入程序生命周期示例

opts 必须由宿主填入一致的配置、存储和市场；这个函数只展示所有者负责的生命周期，不会自动加载策略或启动 trader。不要从任务自身的退出回调中调用 Join。

```go
package embedding

import botruntime "github.com/banbox/banbot/runtime"

func RunTask(opts botruntime.Options, run func(*botruntime.Runtime) error) error {
    process := botruntime.NewProcess()
    defer process.Close()
    task, err := process.NewRuntime(opts)
    if err != nil { return err }
    defer func() { task.Close(); task.Join() }()
    return run(task)
}
```

## 停止、关闭与等待

`Stop` 只关闭接纳并传播取消，不执行完整资源关闭；`(*Process).Stop()` 对其全部 Runtime 如此，`ProcessSet`（进程根 `entry.Root` 创建 Process 时经 `WithProcessSet` 交给它们，`NewProcess` 缺省各用私有集合）的 `Stop()` 对集合内全部活动 Process 如此，`StopAndWait()` 另外等待其清理完成（用于进程退出）；`WithKillSwitch` 让同一进程根的 Process 共享熔断开关。没有包级 Process 登记。资源所有者调用 `Close` 请求关闭，再调用 `Join` 等待关闭完成；没有请求 `Close` 时，`Join` 是 no-op。回调内调用 `Close` 会异步完成关闭，须由外部 owner 调用 `Join`，避免等待自身。`Close` 协调 stop、已注册工作等待、reset 与借用释放；`OnClose` 注册 stop，`OnCloseWait` 注册 join。自建 goroutine 只有接入 callback/lifecycle 才在此范围内。Web/RPC server 的 Stop/Join 是各自组件生命周期，不能套用为 Runtime 的关闭顺序。

Process.Close 等待其任务/构造并释放共享账户和 registry；入口随后关闭自己创建的 Storage 和场所会话（`Markets.Close()`）。borrowed scheduler 不 Stop，owned scheduler 的唯一 claim 防止多 owner 双重关闭。共享账户 borrower 退出不能关闭其他策略仍使用的物理账户。

## 依赖边界与验证

任务状态只能经显式传入的依赖到达：`entry` 构建 `runtime.Runtime`，再投影为 `biz.RuntimeDeps` / `data.RuntimeDeps` / `goods.FilterContext`。市场为 `deps.Markets`（品种所在市场 `deps.Symbols.MarketOf(ins)`，其行情场所 `DataExchange()`、下单场所 `TradeExchange()`；账户的场所 `deps.Markets.AccountExchange(account)`），市场身份为 `deps.Core.MarketRefs()`，品种为 `deps.Symbols`，价格为 `deps.Market.Prices`，订单为 `deps.Orders`，策略为 `deps.Strategies`，配置为 `deps.Config` 快照，时钟为 `deps.Clock`；依赖缺失时返回错误或中性值，不回退到进程级状态。`runtime/plan` 的 `Inspect` 使用局部状态。

进程级保留的内容：core 的 `Ctx`/版本常量（运行模式只在 `core.State`，没有包级模拟时钟）、config 的数据目录与语言消息表、策略/数据源/品种挑选器的静态注册表，以及 kill switch。

见[entry](entry.md)、[biz](biz.md)、[marketstate](marketstate.md)、[notify/channel](rpc.md)、[web](web.md)及[因子](factor.md)。局部/default/race 测试不能代替真实数据库与 venue 会话验收。
