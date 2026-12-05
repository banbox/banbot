# F3 任务与巡检状态恢复

## 完成项与改动文件

| 提交 | 实现与文件 |
| --- | --- |
| `48c4f12` | `web/dev/task_recovery.go`、`task_execution_*.go` 及开发端任务入口登记执行锁。开发 Web 和 MCP stdio 启动时将无执行者的下载、导入、回测和优化标为 `interrupted`（6），保留进度、输入和产物。仍有执行者的任务保持原状态并定期复查。任务中心、下载详情、回测列表、优化页及 MCP 状态使用同一持久状态。任务中心复用回测重跑接口，下载、导入和优化可从原提交入口重新提交。`entry/mcp.go` 接入只读 stdio 启动检查，`web/ui/src/routes/(dev)/` 和 `web/ui/messages/` 更新双语界面。 |
| `2e452bb` | `web/inspect/inspect.go`、`alert_state*.go` 将告警去重保存在目标的 `results_dir`。每个节点和账户一个文件，只保留已知规则的时间戳，最多读取 4 KiB。状态在规则恢复或 `repeat_after` 到期时清理，经同目录同步和原子替换后才交给通知队列。 |
| `8b11e47` | `web/mcp/gateway/{config,node}.go` 与 `web/live/mcp_gateway_read.go` 在缓存命中时确认节点当前授权。收到授权拒绝后按节点、主体、账户失效缓存，并拒绝该范围的旧在途结果。成功响应提供节点读取时间 `data_at`，保留网关取数时间 `updated_at`。兼容旧节点的完整读取。 |

三项均增加回归测试。项目说明同步至 `doc/project/08_entry_opt_web_rpc.md`，用户说明同步至双语 `bandoc/*/guide/{bot_usage,live_trading}.md` 及 `docker/gateway.md`。

## 验证

- `TMPDIR=/private/tmp go build ./...`、`go test ./web/dev ./entry ./web/live ./web/inspect ./web/mcp/... -count=1` 和同范围 `go vet` 通过。
- 对任务恢复、下载、巡检去重和网关缓存运行定向 `go test -race` 通过。回归包含存活进程及子进程保留状态、无执行者转终态、HTTP 与 MCP 状态一致、重跑产生新任务 ID、拒绝跨来源重跑、去重窗口与存盘失败、授权隔离及拒绝在途旧结果。
- `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build ./web/dev ./web/inspect` 通过。
- `npm run build` 通过。`npm run check` 为 0 错误、14 个警告，警告位于 4 个未改文件。全部 118 个前端 Node 测试通过。
- 用本地构建与模拟 API 在 Chrome 390 px 视口检查了中英文任务详情、下载详情和重跑入口。页面宽度为 390 px。真实 SQLite 的重跑由 Go HTTP 测试覆盖。

## 性能

按任务约定豁免与 `d3fda2b` 的性能脚本对比。本次只改开发命令装配、`web/` 和文档，未测量基线差值。

- 任务锁位于开发端的任务启动、完成和宿主启动恢复边界。现有回测和优化子进程只额外继承一个文件句柄，无逐 bar/tick 操作或产物计算改动。
- 去重读取和原子落盘只在独立巡检进程中执行，通知仍使用原异步队列。
- 网关授权确认位于只读 HTTP 请求路径，占用原有节点超时和并发配额。它不调用撮合、下单、策略回调或行情热路径。
- UI 只读取任务状态或通过既有开发 API 提交任务。项目依赖和核心包未改动。

## 偏离与剩余风险

- 当前检出和本地 Git 引用中没有 `result-integrate2.md`。使用用户任务说明、第二轮方案、验收文档及 A1、A3、A6 的独立结果文档核对范围。
- 升级前结束旧版本开发 Web 与 MCP 实例。旧进程没有执行锁，无法证明仍拥有历史运行中任务。下载、导入和优化使用已有表单重新提交，原任务保留。独立归档因子研究沿用其既有恢复行为。
- 每个巡检目标由一个常驻进程写入。按先登记后入队的顺序，进程在两步之间退出时，该轮告警可能漏发，持续问题在窗口到期后可再次触发。真实企业微信和邮件未联调。
- 网关在节点加载新授权后，通过下一次节点请求感知撤权。旧节点返回新鲜数据及 `data_at: null`，不提供命中加速。远程代理与正式部署未联调。Windows 完成交叉构建，未做实机验证。
