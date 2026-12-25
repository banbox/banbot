# script：沙箱 JS 引擎内核

基于 goja（纯 Go）。所有接入点都是固定 `Slot`（入口函数、输入输出契约、能力上限固定），能力只能由 Go 宿主在绑定 `ctx` 时授予，脚本无法自行提权。契约见 `api.go`，设计见 `doc/project/04_strategy_runtime.md` 与 `doc/project/08_entry_opt_web_rpc.md`。

## 文件

| 文件 | 内容 |
|---|---|
| `api.go` | 导出类型与接口契约（只做向后兼容增补） |
| `engine.go` | `Compile`、`(*Program).Call`、运行时池、错误转换、`DataMissing` |
| `ctx.go` | `ctx.*` 模块绑定（data/query/notify/enter/exit/setStop/ui/kv/log）与 console |
| `slots.go` | 7 个 `SlotSpec`（`Spec/Specs`）、输出规范化、写给 Agent 的 InputDoc/OutputDoc |
| `confirm.go` | `Confirm(Operation)` 纯函数确认策略（真实账户含 trade：无 `PreAuthorized` 即 Blocked，有预授权规则则需确认并附规则摘要） |
| `store.go` | `Store` 接口与 `NewFileStore`：追加版本 + `index.json`，原子写 |
| `events.go` | `EventStore`：自动回滚事件持久化到 `<name>/events.json`（上限 50，原子写）；`RecordAutoRollbacks` 供 `RegistryOptions.OnAutoRollback`，`Shared` 默认挂载；`index.json` 含 `activatedMS` 激活时间 |
| `registry.go` | `Registry`：原子热切换、回滚、健康守护自动回滚、订阅 |
| `shared.go` | `SharedSet`：同一进程所有者的脚本目录共用一套 Store 与 Registry，激活/回滚对所有宿主生效 |
| `kb_ref.go` | 把知识库 script 主题中的标记替换为由 `Specs` 生成的 API 参考 |
| `hosts/` | `script.Providers` 在 Go 侧的实现（读行情/订单/账户；因子 runner 脚本钩子适配 `runner_hooks.go`） |
| `rules.go` | 意图动作与 signal 入口名常量、`MarketReader`（`ctx.data.ticker/funding` 的行情与资金费率接口） |
| `signal/` | 信号脚本 `Runner`（每个脚本串行、不同脚本并发）与站点托管规则的 `RuleHost`、`Replay`、事件日志、止损守卫 |
| `stratjs/` | `js:<name>` 脚本策略，把 `SlotSpec` 策略程序适配为 time_series `TradeStrat`；示例 `examples/ma_cross.js` |

## 脚本约定

```js
const meta = {name:'my_script', slot:'research', capabilities:['data.read'], params:{n:5}};
function run(ctx) { /* ... */ }
```

- 严格模式，单文件，无 import/require/网络/文件/定时器；`eval` 与 `Function` 构造器被禁用。
- 顶层只能定义 `meta` 与函数，Compile 时会在“裸运行时”（不含任何宿主函数，200ms 预算）里运行一次顶层来读取 `meta`。**不要依赖顶层可变全局变量**：每个 Program 有一个运行时池（上限 `min(GOMAXPROCS,8)`），实例间不共享顶层状态，状态只能放 `ctx.state`。
- `meta` 允许字段：name、version、stateVersion、slot、doc、capabilities、params、timeframes、warmup、subs。未知字段报 `meta` 错误。`meta.name` 为空时取 `Compile` 的 name 参数，须匹配 `[a-z0-9_\-]{1,64}`。
- strategy 槽 `onBar` 与 `onData` 互斥，`onOrder` 可选（未定义时 `Call` 直接返回空 Result）。入口可以是函数声明或顶层 const 箭头函数。

## signal 槽与规则

- 入口 `onBar` / `onTick` / `onOrder` 至少定义一个；定义了某个入口，启用配置就必须给它触发器（`timeframes` 或 `cron`、`tick_ms`、`order_events`），多给或少给都拒绝。
- 仅 signal 槽有 `ctx.setStop({orderId,price})`、`ctx.exit({orderId})`；其他槽调用抛错。`ctx.data.ticker/funding` 属 `data.read`。
- `onOrder` 的 `ctx.change` 为 `enter_fill`/`exit_fill`/`enter_rejected`。`ctx.enter` 只提交，之后被拒的开仓走 `enter_rejected`（`ctx.order.reason`），记过状态的脚本在此撤销。
- 止损是 bot 进程内的软件止损，bot 停机期间不保护仓位。
- 规则（`RuleHost`）造成的平仓记 `closed` 事件并立即通知（`signal/outcome.go`）：规则移动的止损（未给 `tag` 时出场标签为 `script_stop`）、规则的 `ctx.exit`、规则开仓订单的止损/止盈、止损守卫的补救平仓。`detail` 带 `reason`（出场标签）、`side`、`exit_price`、`profit`、`profit_rate`；归属记录写入账本，规则停用、移除或重启后仍生效。其他原因（策略、用户）关闭订单不记。
- 规则开仓的订单入场标签为 `ctx.enter` 的 `tag`（缺省 `rule`）。
- 超时分责：单次调用超时且脚本线程 CPU 时间不足预算一半（主机过载或读数太慢）时记为跳过（`ScriptError.Starved`），不计入连续失败、不触发自动停用；可交易规则连续 5 次跳过记 `protection_lost`（`reason=starved`）并通知一次，成功一次后重新计数。豁免有上限（`Runner.runaway`，自上次成功起的 1 小时内）：跳过调用累计的线程 CPU 时间达到单次预算的 3 倍，或在本运行器其他规则完成不少于 10 次调用的同时被跳过超过 10 次，则之后的超时按脚本失败计（可交易规则随后自动停用并记 `protection_lost`）。主机过载、其他规则也完不成时不触发。无 CPU 时钟的平台（非 linux/darwin）一律计为脚本超时。
- 顶层加载（`Compile` 与运行时池新建实例，预算 `TopLevelBudget` = 200 ms）按线程 CPU 时间分责：线程用到的 CPU 不足预算一半时以更长的墙钟上限重试（200 ms、1 s、2 s，累计 CPU 不超过预算 2 倍）；仍跑不完返回 `timeout` 且 `Starved`/`Retry`（消息说明主机过忙，`CPU`/`Budget` 带用量），否则是脚本超时。
- 回放（`signal.Replay`）里 `Starved` 的调用不计入 `evaluations` 与 `errors`：`ReplayResult.StarvedEvaluations`（`starved_evaluations`）给出个数，`Incomplete` 列一条说明。
- `Replay` 的 `incomplete` 列出没看到的内容（某品种周期缺失超过 5% 的窗口 K 线、超过 5% 的调用无数据、到达回放时限、合成持仓无价格）；非空即该回放不能算测试过规则。`position.entry_price` 为 0 时取 `entry_at`（缺省窗口起点）的价格，实际使用的持仓回写在 `position`；`errors` 带脚本行号。
- 沙箱限制：单次调用时间预算（中断）；`repeat/padStart/padEnd/fill/join/Array.from` 有长度上限，删除了 `ArrayBuffer` 与全部类型化数组；`JSON.parse` 文本 ≤4 MiB，`JSON.stringify` ≤20 万节点/8 MiB/200 层；回溯正则（前瞻、反向引用）单次匹配 ≤500 ms；notify 字段与 intent 参数 ≤16 KiB，规则的 `ctx.state` ≤64 KiB、`ctx.kv` 总量 ≤1 MiB。
- 内存看门狗（`limits.go`、`memwatch.go`，signal/research/ui/filter 槽）：调用期间每 2 ms 采样进程堆与 goroutine 栈，增长超过预算（默认 256 MiB；环境变量 `BanScriptMaxHeapMB` 或 `SetHeapLimit`，0 关闭）即中断并返回 `limit` 错误。增长按进程计，同时运行的调用共担（站点规则宿主串行执行）。
- 卡死放弃：上述槽在独立 goroutine 执行，超出时间预算 1 s 仍未返回（卡在原生调用里）即放弃该运行时并返回 `timeout`，池槽位归还；`Runner` 移除脚本、Kill 与关停不会无限等待。
- **仍无法限制**：单个原生操作（超大数组/字符串上的内置函数、大对象的导出）内部不可中断——看门狗与超时只在它结束后生效，被放弃的 goroutine 继续占用 CPU 与内存直到该操作结束；预算是“超过后中断”，瞬时峰值可超出。需要硬上限时用 `script/sandbox` 在子进程里执行。strategy/entry_filter/portfolio 槽（策略自己的回测热路径）不设看门狗。

示例规则在 `signal/examples/`（Go 包 `script/signal/examples`：`Names()`、`Source(name)`、`FS()`，宿主直接引用，不复制）。

## 能力与确定性

- 有效能力 = `CallInput.Granted ∩ SlotSpec.Allowed ∩ Meta.Capabilities`。未授予的模块访问抛 `capability not granted: xxx`（`kind=capability`，Hint 说明是 meta 未声明、slot 不允许还是宿主未授权）。非 dry-run 且缺少对应 Provider（Notify/Intents/UI/KV）同样视为不可用。
- `ctx.net` 目前不提供（Providers 无网络后端），`net` 能力只通过 `Confirm` 的确认策略约束。
- `Math.random` 由 `CallInput.Seed` 确定性生成；`Date.now()/new Date()` 取 `AsOfMS`（为 0 且非回测时取真实时间）。同 seed/asof/输入的两次调用结果一致（前提是脚本不依赖顶层可变状态）。
- 输入字段（`CallInput.Input`）以 goja 对 Go `map[string]any` 的包装暴露，保留自定义字段与 NULL（`null`），不走 typed OHLCV 快速路径。需要指标等宿主函数时，宿主在 `Input["ta"]` 放入 `*script.Module`（原生方法，抛错用 `panic(rt.NewTypeError(...))`，脚本可 try/catch），或直接放 `map[string]any{"rsi": func(...)}`。
- `ctx.state` 是调用方传入的 map，就地修改，脚本失败时已做的修改**不会回滚**（宿主应在失败时丢弃该 state 或自行快照）。
- PIT：`ctx.data.series` 把 `end` 钳制到 `AsOfMS`，并把 `AsOfMS` 写入 `SeriesReq`；DataReader 仍须自行强制并禁止触发下载，缺数据返回 `DataMissing(...)`（脚本原样得到 `kind=data_missing`）。

## 效应与失败语义

- ctx.notify/enter/exit/setStop/ui/kv.set 只收集进 `Result`。`dryRun=false` 且调用成功后才按 KV → Notify → Intents → UI 顺序分发；失败/超时/limit 的调用不产生任何分发。`dryRun=true` 永不调用 Providers 的写接口。KV 在同一次调用内读自己的写入，捕获的写入同时列在 `Result.KV`。信号运行器用 `dryRun=true` 调用，成功后自行保存 `Result.KV` 并分发效应。
- 限制：Notice/Intent/UI/KV 写各 100 条；日志 200 行/16KiB（Pure 槽丢弃日志）；输出 JSON ≤1MiB；调用栈深 1000；单次读取行数 50 万；源码 256KiB。超限为 `kind=limit`，且不可被脚本 try/catch 吞掉。
- 超时用 `time.AfterFunc + vm.Interrupt`（`kind=timeout`，运行时实例被丢弃重建）；宿主 panic 被回收为 `kind=runtime`。
- `ScriptError.Kind`：syntax / meta / capability / timeout / runtime / output / data_missing / limit，带行列与可操作 Hint。

## Store / Registry

- Store 的 hash 是规范化源码的 sha256（用于幂等：与最新版本相同则返回已有版本）；`Program.Hash` 是 sha256(规范化源码 + meta JSON)，二者不同。
- Registry 用 `atomic.Pointer` 切换，进行中的调用持有旧 `*Program` 不受影响。`ReportFailure` 连续 `MaxFailures`（默认 5）次后回滚到更早的健康版本；没有可用版本则停用。被判坏的版本不会被再次自动回滚到，显式 `Activate` 会清除其坏标记。

## 性能

热路径（strategy 槽每 bar 一次回调）的设计：

- **ctx 复用**：每个运行时实例只有一个 `ctx` 动态对象（`ctx.go` 的 `ctxView`），每次调用只重置视图，不再新建对象、逐字段转换输入。`params/state/script` 与对象型输入字段在首次读取时才转换，并在本次调用内缓存（同一调用内 `ctx.bar === ctx.bar`）；脚本对 `ctx` 的写入只在本次调用内可见。固定字段（params、state、asof、backtest、slot、script、log、能力模块）优先于同名输入键。
- **输入可惰性**：`CallInput.Input` 的值可以是 `script.Lazy`（首次读取时才计算）或 `*script.Module`（`ModuleSpec` 中的原生方法，每个运行时只建一次对象，方法拿到本次调用的 `Host`；`ctx.ta` 即如此）。宿主因此可以在整个 Job 生命周期内复用同一个 Input map。`DataSeries.Values` 仍以 `map[string]any` 原样暴露，自定义字段与 `null` 保留。
- **调用开销**：能力集用位掩码；`callState` 随实例复用；超时用每实例一个可复用的 `time.Timer`；`CallInput.SeedFunc` 让宿主把 `Math.random` 种子的计算推迟到脚本真正用到随机数时；入口集合、能力上限、全部入口名只在 `slots.go` 定义（`SlotSpec.Entries/IsEntry`）。
- **基准**：`go test -bench DualMA -benchmem ./script/stratjs/`（`BenchmarkJSDualMA` 与 `BenchmarkNativeDualMA` 喂同一份 K 线，JS 版即 `examples/ma_cross.js`），`TestJSDualMAOverheadBound` 断言 JS/原生比值与 allocs 不超过记录的上限。当前（Apple M 系列）约 2.2µs/bar、41 allocs，是原生回调的约 4 倍；`go test -bench . ./script/`：strategy 槽 `BenchmarkStrategyOnBar` 约 0.8µs/op、14 allocs。

## 真实账户交易（预授权规则）

真实账户上脚本 trade 默认 Blocked（`Operation.LiveAccount && !PreAuthorized`）。解除的唯一途径是**人工创建的预授权规则**（`biz/control/script_preauth.go`，存于脚本目录（`BanScriptDir`，缺省 `<data_dir>/scripts`）的 `script-preauth.sqlite`）：绑定脚本名与程序哈希（哈希变化即失效）、账户、carrier、品种白名单、单笔上限 `max_cost`、每日名义额与次数、`reduce_only`、有效期（至多 7 天）。`Confirm` 只看宿主传入的 `PreAuthorized/PreAuthSummary`，不读规则存储；有规则时仍 `Required`，预览提示含规则摘要、账户、carrier 与 max_cost。意图级检查与额度预占由 `control.ScriptPreAuthGuard.Check`/`CheckIntent` 完成（`api_server.mcp.allow_real_account`、熔断、规则、品种、金额均在其中），被拒绝的意图不算脚本失败，不触发自动回滚。Agent 只能 `propose_script_preauth`，由人在 dashboard 输入密码批准。

## 子进程执行（`script/sandbox`）

不能与脚本共进程的宿主（站点 API、规则校验/回放）在短命子进程里执行，超内存或超时即杀：

- 子进程：宿主自身二进制的一个子命令，`main` 中调用 `sandbox.ServeReplay(ctx, sources)`（任意任务用 `sandbox.Serve(ctx, handle)`），返回后退出。`sources` 为 `nil` 时只读请求里的 `bars`；否则由子进程打开自己的 `signal.BarReader`/`script.DataReader`。
- 父进程：`sandbox.RunReplay(ctx, cmd, req, sandbox.Limits{MemoryBytes, Timeout})`，默认 512 MiB / 60 s。`req` 为 `{account, rule{id,version,hash,source,activation}, from_ms, to_ms, position?, max_evaluations?, bars:[{symbol,tf,rows:[{time,open,high,low,close,volume}]}], compile_only}`，应答 `{result: ReplayResult, hash}`。超限返回 `sandbox.ErrMemory` / `sandbox.ErrTimeout`，编译/回放错误原文返回。`cmd.Env` 由宿主决定（不要带密钥）。
- 限额：Linux 用 `RLIMIT_DATA`（内核拒绝分配，子进程死亡）+ 子进程自查堆/栈 + 父进程查常驻内存；其他系统只有后两者。
