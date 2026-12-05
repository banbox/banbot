# core-factor-hub 交付结果

## 完成项

- WP13 的 sender PID、最近成功对账、当前对账状态和最近一次亏损熔断已存在，沿用原 RPC。仅绑定账户读取器的因子 Hub 机器人现在也能查询虚拟持仓、在途单与执行状态。
- `/dash/factor` 显示最新已接受计划的因子目标、账本虚拟持仓及步数差值。该页面还按策略展示固定配对、滚动配对和篮子的成员、模型方向、退场和已知缺腿状态。启用 API 的因子实盘入口发布订阅的当前代供读取。`/dash/exec` 按需查询相同的因子目标。
- 总览增加策略信号和任务进度表。连续交易市场按最近 K 线收盘加一周期估算下根收盘。逾期达到 `max(15 秒, 一周期)` 触发停滞，追上最近已结束的 K 线后恢复。进度读取复用 `InitBar` 的锁。

## 改动文件

| 范围 | 文件 |
|---|---|
| Hub 只读能力 | `biz/hub_account_reader.go` |
| 因子启动与当前代 | `entry/factor_hub.go`、`entry/factor_live.go`、`runtime/runtime.go`、`runtime/shared_sources_update.go`、`runtime/shared_sources_update_test.go` |
| 配对模型状态 | `factor/runner/{baskets,live,live_dashboard,live_policy,pairs,report,rolling_pairs}.go`，以及 `live_dashboard_test.go`、`rolling_pairs_test.go` |
| 策略进度 | `strat/{execution_state,state_accessors}.go`、`web/live/{strategy_status,strategy_status_test,service_reads}.go` |
| 仪表盘接口 | `web/live/{biz,factor_api,factor_api_test,mcp_tools,status_api}.go` |
| 页面与本地化 | `web/ui/src/routes/dash/{board,exec,factor}/+page.svelte`、`web/ui/src/lib/dash/{events.ts,FactorPositions.svelte}`、`web/ui/src/lib/results/live-api.ts`、`web/ui/messages/{en-US,zh-CN}.json` |
| 专项基准 | `strat/dashboard_bar_benchmark_test.go`、`factor/runner/dashboard_live_benchmark_test.go`、`runtime/{dashboard_order_benchmark_test,embedded_hub_facade_test}.go` |
| 当前实现文档 | `doc/project/{04_strategy_runtime,05_biz_orders_live,07_factor_engine,08_entry_opt_web_rpc}.md` |
| 依赖仓库 | banta、banexg 改动文件均为 0 |

## 前后对比

固定 `TestBacktestBaselineGolden` 夹具有 22,352 根输入 K 线，产生 5,226 笔订单。三个版本均逐字节比对同一黄金文件。各版本内部再运行一次，逐字节比较订单与权益序列。两个基线检出的黄金文件经 `cmp` 相同。解压订单文本 SHA-256 为 `4242cbb96bbebf99f0fc4356e56c1d115530edebceb0a934e69c0ee48a37e803`，权益与摘要为 `7c5b855a35d6a594a45039465df0e236017ca72bd4638a42dc23cd14229cb5b5`。

## 测试

- `TMPDIR=/private/tmp go build ./...` 通过。`biz`、`data`、`opt`、`strat`、`factor/runner`、`entry` 和 `web/live` 全包测试通过。`execution` 首轮遇到共享临时目录的 sender 租约冲突，使用独立的 `/private/tmp` 子目录后全包通过。
- `runtime` 的内嵌 Hub、实盘订阅更新和当前代导出专项测试通过。因子配对、策略阈值、HTTP 账户隔离和当前代导出的专项竞态测试通过。相关包的 `go vet` 和 `git diff --check` 通过。
- `web/ui` 的 `npm run build` 和 10 个 Node 测试通过。时区测试用已安装的 Rolldown 打包后运行。标准 `npm run check` 的 `$lib` 解析指向了主仓库，临时配置指向当前 worktree 后 Svelte 检查得到 0 个错误、15 个告警。

## 性能

初测在改动前预编译 `d3fda2b` 和 `4c1ec18` 的测试二进制，各跑 10 个带 `-benchmem` 的样本和 5 次固定回测。初测分批运行的机器负载变化较大。验收复测在 Apple M6、Go 1.27.3、`GOMAXPROCS=1` 下串行交错运行三版。每项微基准 10 个样本，固定回测每版独立启动 9 次。Go overlay 让两基线使用同一套新增基准，并将固定夹具的日志级别设为 Error。overlay 与原始日志位于 `/private/tmp/core-factor-hub`。表中为中位数，变化按两套基线的顺序列出。

| 指标 | d3fda2b | 4c1ec18 | 改后 | 变化 % | 结论 |
|---|---:|---:|---:|---:|---|
| 固定回测墙钟，s | 1.45 | 1.46 | 1.46 | +0.69 / 0.00 | 达标 |
| 固定回测用户 CPU，s | 1.41 | 1.40 | 1.41 | 0.00 / +0.71 | 达标 |
| 固定回测峰值 RSS，MB | 92.86 | 92.54 | 93.39 | +0.56 / +0.92 | 达标 |
| 回测基准，ms/op | 303.34 | 286.49 | 278.28 | −8.26 / −2.87 | 达标 |
| 回测吞吐，bar/s | 73,685 | 78,020 | 80,321 | +9.01 / +2.95 | 达标 |
| 回测分配，MB/op | 216.831 | 216.917 | 217.476 | +0.30 / +0.26 | 达标 |
| 回测分配次数，allocs/op | 3,178,106.5 | 3,178,106 | 3,178,106 | <0.01 / 0.00 | 达标 |
| 策略 `InitBar`，ns/op | 37.795 | 38.585 | 38.335 | +1.43 / −0.65 | 达标 |
| 策略 `InitBar`，B/op、allocs/op | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 达标 |
| 单 / 十策略消费的指标与回调，ms/op | 3.210 / 19.166 | 3.172 / 18.560 | 3.184 / 18.495 | −0.80、−3.50 / +0.39、−0.35 | 达标 |
| 因子双品种 bar＋tick 决策周期，µs/op | 45.558 | 43.231 | 42.604 | −6.48 / −1.45 | 达标 |
| 因子决策周期，B/op、allocs/op | 48,570 / 599 | 48,570 / 599 | 48,570 / 599 | 0 / 0 | 达标 |
| 因子 bar＋tick 夹具峰值 RSS，MB | 38.90 | 39.01 | 39.17 | +0.72 / +0.42 | 达标 |
| Hub 模拟入场＋退出，ms/op | 282.56 | 275.08 | 256.34 | −9.28 / −6.81 | 达标 |
| Hub 模拟入场＋退出，MB/op | 11.173 | 10.590 | 10.272 | −8.07 / −3.01 | 达标 |
| Hub 模拟入场＋退出，allocs/op | 167,642.5 | 160,310.5 | 155,772.5 | −7.08 / −2.83 | 达标 |
| Hub 模拟下单夹具峰值 RSS，MB | 52.33 | 52.23 | 53.64 | +2.50 / +2.70 | 达标 |

固定回测的最小墙钟分别为 1.40 / 1.40 / 1.41 s，最小用户 CPU 分别为 1.36 / 1.36 / 1.37 s。两类实盘夹具的峰值 RSS 各取 7 个独立进程样本的中位数，每次执行 10,000 个因子决策周期或 3 次 Hub 下单往返。因子快照避开了行情回调用于判定是否尝试执行的 `workMu`。构建区间标记写在已有的状态锁区间，无请求时没有逐 bar 快照分配、额外加锁或日志。

| 主动读取开销，10 样本中位数 | 耗时 | B/op | allocs/op |
|---|---:|---:|---:|
| 读取 16 个配对 | 0.79 µs | 2,464 | 33 |
| 配对读取遇到忙碌锁 | 1.71 ns | 0 | 0 |
| 读取并序列化 10 个策略任务 | 3.58 µs | 2,225 | 4 |
| 读取并序列化 100 个策略任务 | 41.22 µs | 21,941 | 4 |
| 读取并序列化 1,000 个策略任务 | 467.63 µs | 220,882 | 4 |

## 未完成与风险

- WP13 的持久化熔断检查点只保留最近一次触发。该口径仍用于执行页。
- 无可用 K 线时间或需要交易时段日历的策略任务显示未知。配对 builder 计算中或已停止时，查询可返回不可用。旧 Hub 缺少目标 RPC 时仍返回其可读的账本快照。
- 性能验证覆盖进程内仿真、策略回调和本地 Hub 下单往返。真实交易所网络时延、实盘长期 RSS 和多账户并发轮询仍缺少实测。
