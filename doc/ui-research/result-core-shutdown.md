# Core Shutdown 实盘停机与恢复观测

## 完成项

- 时序、因子和混合机器人的退出，以及 Hub 账户宿主关闭，生成独立的只读时间轴。记录启动、停机请求、原有清理结果、执行恢复和私有账户报告侧的断连/恢复/异常。
- 启动恢复记录订单回查的结果。原有对账验证仓位和账本；仍在工作的订单以及无法证实终态的订单显示「未确认」。原有停机步骤只关闭和等待组件，所以停机中的撤单、终态查询和仓位核实分别显示「未执行」。
- 记录通过运行身份范围内的本地 JSON 文件原子写入，保存当次及上次各最多 64 条。重启后，上次缺少停止时间时显示「中断」与最后观察到的事件。记录仅包含阶段、结果和时间。可用 `BANBOT_LIFECYCLE=off` 关闭本进程采集。
- 总览使用账户鉴权的 `GET /api/bot/lifecycle` 以及独立的 `lifecycle` WebSocket 订阅。Hub 机器人可经私有 Unix socket 获取对应账户宿主记录。旧 Hub 缺少该能力时仍展示机器人记录。

## 改动文件

| 范围 | 文件 |
| --- | --- |
| 生命周期持久化 | `internal/lifecycle/journal.go`、`journal_test.go`、`lock_{unix,windows,other}.go` |
| 机器人和 Hub 接线 | `entry/{lifecycle,time_series_execution,time_series_hub,factor_live,factor_hub,hub_account}.go`、`live/crypto_trader.go` |
| 执行恢复及账户宿主接口 | `execution/{lifecycle,lifecycle_test,account_service,account_service_reports,account_transient,hub,hub_rpc}.go` |
| 实盘只读接口与推送 | `web/live/{lifecycle,lifecycle_test,biz,main,events_ws}.go` |
| 总览及文案 | `web/ui/src/routes/dash/board/+page.svelte`、`web/ui/src/lib/dash/{Lifecycle.svelte,lifecycle.ts,lifecycle.test.mjs,events-protocol.ts,events-protocol.test.mjs}` 和 `web/ui/messages/{zh-CN,en-US}.json` |
| 项目文档 | `doc/project/{05_biz_orders_live,06_execution,08_entry_opt_web_rpc,README}.md` |
| 依赖仓库 | banta 与 banexg 无修改。`go.mod` 使用原依赖版本。 |

## 回测前后对比

- 复用 `biz/bt_baseline_test.go` 的固定合成行情、策略与完整 `Trader → 策略 → 撮合 → 钱包` 路径。六品种夹具每轮 22,352 bar。候选和两份基线共 21 份权益输出逐字节一致。订单输出在同一基线重复运行时也有浮点末位差异，仓库的多品种 golden 测试对此使用已有数值容差。
- 逐字节校验使用同一夹具的 BTC 单品种、`bl:ma_cross`、固定 4,000 根交易 bar 加 40 根预热 bar，并保留原始数值序列化。候选和两个基线各跑 10 次，每次 101 笔订单、21 行权益数据。30 份原始订单输出 SHA-256 均为 `fa45897b353c4598996896ccdd731b75c57ccc7147d4593b2d19f01be3f09b06`，权益输出均为 `2fd3766ae9b469f94d4e67c28936c90a770e874daab0e5ae3ef766dd82e84102`。

## 性能

Apple M6、darwin/arm64、Go 1.27.3。`d3fda2b` 从只读基线工作树构建，`4c1ec18` 用本工作树的基线源码归档副本构建。实现前对两份基线运行 10 次 `-benchmem` 和 6 次回测；实现后使用同一夹具交错轮换三版，统一采样参数。下表为自写脚本计算的中位数，变化列依次相对 `d3fda2b` 和 `4c1ec18`，耗时负值表示更快。

| 指标 | `d3fda2b` | `4c1ec18` | 改后 | 变化 | 结论 |
| --- | ---: | ---: | ---: | ---: | --- |
| 多品种回测，ms/op（10 次） | 360.622 | 360.173 | 336.563 | −6.67% / −6.56% | 达标 |
| 多品种回测，B/op | 216,843,848 | 218,734,741 | 216,929,694 | +0.04% / −0.83% | 达标 |
| 多品种回测，allocs/op | 3,179,462 | 3,179,463 | 3,179,462 | 0.00% / 0.00% | 达标 |
| 端到端回测墙钟，s（6 次） | 2.275 | 2.045 | 2.080 | −8.57% / +1.71% | 达标 |
| 端到端回测用户 CPU，s | 2.155 | 1.975 | 2.010 | −6.73% / +1.77% | 达标 |
| 端到端回测峰值 RSS，bytes | 88,776,704 | 88,612,864 | 88,170,496 | −0.68% / −0.50% | 达标 |
| 实盘模拟 tick/bar 批次，ms/op（10 次） | 7.562 | 7.231 | 7.278 | −3.75% / +0.65% | 达标 |
| 实盘模拟 tick/bar，B/op | 8,391,962 | 8,391,827 | 8,391,946 | 0.00% / 0.00% | 达标 |
| 实盘模拟 tick/bar，allocs/op | 50,421 | 50,420 | 50,421 | 0.00% / 0.00% | 达标 |
| 实盘模拟 tick/bar 峰值 RSS，bytes（7 次） | 38,944,768 | 39,075,840 | 39,075,840 | +0.34% / 0.00% | 达标 |
| 模拟执行器发单，µs/op（15 次复测） | 76.081 | 81.779 | 76.289 | +0.27% / −6.71% | 复测达标 |
| 模拟执行器发单，B/op | 60,772 | 60,763 | 60,769 | 0.00% / +0.01% | 达标 |
| 模拟执行器发单，allocs/op | 844 | 844 | 844 | 0.00% / 0.00% | 达标 |
| 模拟执行器发单峰值 RSS，bytes | 29,917,184 | 29,900,800 | 29,704,192 | −0.71% / −0.66% | 达标 |

- 端到端计时每个进程运行同一六品种回放 6 遍，包含输出生成，关闭无关日志。受并行会话影响，首轮短样本的墙钟和 CPU 有超过 5% 的波动；延长采样后的墙钟最小值为 1.82 / 1.84 / 1.93 s，用户 CPU 最小值为 1.73 / 1.78 / 1.86 s，退役指令中位数变化为 +0.25% / +0.09%。以同口径交错中位数为判定依据。
- 实盘夹具驱动 `runner.Live.Observe/Flush`，按 24 品种制造 24 轮 bar 和 tick，并验证产生了目标。发单夹具通过已准备的内存账本订单调用 `OwnerExecutor.Send`，模拟场所确定性回应。500 次/样本的初次长样本相对分支起点为 +5.27%。CPU profile 主要落在 `runtime.kevent` 与账本相关调用，生命周期代码不在调用链上。增加到 1,700 次/样本并交错 15 轮后达标。RPC 的生命周期响应使用独立输出，普通发单、投影等 RPC 沿用原响应结构。
- 采集关闭时，空记录器调用中位数为 **1.755 ns/op、0 B/op、0 allocs/op**，无加锁和 I/O。开启后单次状态落盘含同步和原子替换，中位数为 **7.091 ms/op、2,193 B/op、20 allocs/op**，两种状态均测 10 次。正常 tick、bar 和发单路径没有新增采集调用。开启且无 Web 订阅时仍记录生命周期转换，以便恢复上次运行状态。
- 无持续超标的合成测试指标。RSS 数值为受控夹具的进程峰值。采样脚本、夹具 overlay、原始样本和 CPU profile 位于本工作树未跟踪的 `tmp/core-shutdown-perf/`。

## 验证

- `TMPDIR=/private/tmp go build ./...` 通过。`./internal/lifecycle ./entry ./live ./web/live ./biz ./data ./opt ./strat ./scripts/...` 的整包测试通过。`./execution` 首次运行与其它进程的共享临时 sender lease 冲突，使用 `go test -exec` 为测试二进制指定 `/private/tmp` 下的独立目录后，整包通过。
- `go test -race` 的生命周期专项在 `internal/lifecycle`、`execution`、`web/live` 通过。覆盖强杀与重启、持久文件换写失败、单写入者、事件上限、权威恢复与未终态订单、Hub 账户隔离、HTTP 权限和 WebSocket 刷新。
- `web/ui` 的 `npm run build`、`npm run check` 和总览 Node 测试通过。类型检查 0 个错误、28 条警告，Node 通过 9 项。构建产物的总览路由本地 HTTP 返回 200。

## 未完成与风险

- 现有退出行为没有真实的停机撤单、订单终态确认或仓位核实。执行这三项会增加交易或交易所读操作，本包只显示现有证据。
- 断连证据来自现有私有账户报告与读取故障，未扩大到所有公共行情接入与机器人至 Hub 的连接。进程强杀没有退出时刻可记录。若 Web 服务已关闭，结束状态在重启后可读。
- 文件系统写入失败可能丢失最近的持久化事件。写入结果不参与交易、恢复或退出决策。真实交易所网络、生产常驻负载以及宿主掉电未验证。
- UI 生产构建在本工作树的 `web/ui/dist`。服务端仍按现有 `UIVersion` 选择发布资源。
