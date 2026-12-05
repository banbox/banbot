# f2-approval-reconcile 验收

## 完成项

- dry_run 审批 API 启动时及每 10 秒检查一批最多 64 条 `dispatching` 和 `unknown` 记录。按审批 ID 读取本地 Hub 命令日志，结合远程命令幂等结果和有精确审批 ID 的持久审计，记录已执行、未执行或需人工核实。已知的混合平仓结果保留 `partial` 结果和逐目标回执。开仓需有下游命令回执才归为已执行，成交以订单视图为准。
- 活动派发持有进程间文件锁。中断时操作系统释放锁，缺少证据的中断派发在认领满两分钟后由下一次处理它的对账批次释放并发额度。原审批 ID、派发时间、滚动调用次数和名义金额占用保留。对账流程没有订单写入或派发入口。
- 仪表盘审批详情展示对账结论、证据来源、结论时间和可用的 Hub 证据。与申请人不同的同账户管理员可重新验证密码并标记已核实。审批详情和独立 SQLite 核实审计行在同一事务写入。紧急阻断期间仍可核实。审批、拒绝与人工核实均由仪表盘提交，MCP 可按申请人、节点及账户读取结论。

## 改动文件

| 范围 | 文件 |
| --- | --- |
| 远程命令与审计 | `biz/remote_command_approval{,_test}.go`、`biz/remote_audit{,_test}.go` |
| 审批服务 | `web/live/approval{,_api,_store,_reconcile,_reconcile_test,_dispatch_lock_unix,_dispatch_lock_windows}.go`、`web/live/{main,mcp_diagnostics,ops_api}.go` |
| 仪表盘 | `web/ui/src/routes/dash/approvals/+page.svelte`、`web/ui/src/lib/dash/{approvals,approval-reconciliation}.ts`、`web/ui/messages/{en-US,zh-CN}.json`、`web/ui/scripts/approval-reconciliation.test.mjs` |
| 文档 | `doc/project/{01_foundation,05_biz_orders_live,08_entry_opt_web_rpc}.md`、`doc/help_ui.md`、`web/ui/README.md`、`bandoc/{en-US,zh-CN}/advanced/mcp.md` |

## 验证

- `TMPDIR=/private/tmp go build ./...`、`go test ./web/live ./web/agent ./web/mcp ./biz ./data ./opt ./strat`、`go test -race ./web/live ./biz -run 'Approval|MCPDiagnostics' -count=1`、`go vet ./web/live ./biz` 通过。
- 测试覆盖进程持锁退出后的启动恢复、双连接活动派发保护及定时恢复、释放并发额度并保留派发预算和幂等键、命令成功与派发前拒绝的持久审计回查、精确订单证据和混合目标、并发人工核实只产生一条审计、错误密码、账户隔离、路径穿越，以及 MCP 账户级审计脱敏。
- `npm run build`、`npm run check` 和 `node --test scripts/*.test.mjs` 通过。类型检查 0 错误，保留已有 14 条警告，相关 Node 测试 5 项通过。Chrome 用模拟 API 验证中英文 390 px 页面，提交核实前后无横向溢出，核实后显示操作者和时间，英文流程另验证错误密码反馈与重试。

## 性能说明

- `biz` 新增读取发生在审批对账或详情请求，Hub 证据仅尝试获取现有锁并读取本地内存日志。远程审计保持异步，只有审批命令写入审批 ID。策略、行情、撮合及订单处理回调没有新增审批调用。
- `web/live` 的 SQLite 操作、定时对账、鉴权及审计查询由启用审批的 dry_run API 服务或其请求驱动。仪表盘仅展示控制面数据和提交人工决定。未改依赖库、执行、存储及回测核心路径。
- 对 `d3fda2b` 的第一轮完整门禁 7 组采样，无订阅实盘耗时 +2.10%，时序回测墙钟 -1.36%，因子回测墙钟 -41.97% 且离散度超标。时序、因子与 paper 的核心产物逐字节相同。原始结果在 `/private/tmp/f2-approval-perf.6DCHKc/comparison`。

### 性能未达标项

- 第一轮相对 `d3fda2b` 的无订阅对照，有订阅实盘内存 +5.22%、分配量 +6.27%、耗时 +53.09%，耗时相对 MAD 29.92%。对任务起点 `90fe496` 的 7 组对照中，有订阅实盘内存 +1.72%、分配量 +2.67%、耗时 +5.08%，无订阅耗时 +6.04%，远程审计耗时 +5.82%。原始结果在 `/private/tmp/f2-approval-control.uY1xJh/comparison`。
- 留存二进制再做 7 组交错诊断，相对任务起点，有订阅实盘的总中位数耗时差为 +7.93%，各轮相对差约 -10% 至 +23%，分配量 +1.94%。无订阅实盘耗时 -46.76%，远程审计耗时 +0.92% 且分配量持平。有订阅探针只消费订单事件，未启动审批 API 或对账。诊断未定位到本任务新增的热路径，绝对门禁仍未通过。审批与对账保持默认关闭。原始数据在 `/private/tmp/f2-approval-control.uY1xJh/focused`。

## 未完成、偏离与风险

- 当前检出、主仓库指定路径和本地 Git 历史均缺少 `result-integrate2.md`。使用 `result-a4-live-approval.md` 的遗留项和任务说明核对范围。
- 只在 dry_run 测试夹具与离线 paper 基准验证。真实交易账户未启用。Hub 本身的冻结命令恢复仍使用原命令 ID 与序号。
- 历史远程审计可能没有审批 ID，异步审计也可能丢失或移出最近 1 MiB 的读取范围。缺少肯定证据时保留待人工核实。人工标记仅记录核实动作，订单结果仍以相应证据为准。
- 派发锁跨连接及当前版本进程有效。同节点同数据目录升级应先退出旧版 API 进程，旧版本不会持有新增的派发锁。
