# A1 MCP 契约与工具

分支 `codex/a1-mcp-contract`，起点 `002cc8a`。

## 完成项

- 共用工具响应加入 `request_id`、稳定错误码、重试标志与毫秒间隔。保留 `structuredContent`、文本副本、`isError`、`source` 和原错误字段。区分未登记工具、权限不足、任务仍在运行、限流和幂等冲突。实盘命令部分失败时返回已有提交状态与计数。
- 研究端使用 `read / run / edit`。stdio 与直连回环 HTTP 保留原有任务权限，`--mcp-write` 开启编辑。带转发标记和非回环 HTTP 请求须认证并进入独立只读会话，工具发现和直接调用均受权限控制。
- 回测、优化和下载使用持久 ID 查询阶段、进度、更新时间、终态、重试建议和可用产物。客户端可通过进度令牌和最多 5000 毫秒的等待窗口接收请求内通知，断线后按 ID 查询 SQLite 状态。
- 原生资源提供版本化知识、配置 schema、脱敏回测配置和报告快照及优化试验首屏。原知识和 schema 工具继续可用。原生提示覆盖回测复盘、优化复核和实盘只读巡检。
- 研究端补齐重跑、内联批次、时序数值网格、批次查询、配置和报告快照、回测订单事件链及因子时间线。提交支持幂等，每批最多 64 个任务。继续沿用已有信号、确定性比对和因子参数工具。
- 实盘端补齐订单详情、事件链、停机进度、因子状态、成交诊断和审计查询。读取绑定已授权账户，诊断页最多 200 条，审计分页覆盖最近 200 条匹配记录。

## 改动文件

| 提交 | 文件 |
| --- | --- |
| `347951e` 共用协议 | `web/mcp/{registry,transport,transport_test,content,errors,progress}.go`，`doc/project/README.md` |
| `d0cc906` 研究端 | `web/dev/mcp_{artifacts,artifacts_test,data,research_tasks,research_tasks_test,resources,resources_test,runtime,task_status,task_status_test,tools,tools_test}.go`，`web/dev/{service_cancel,service_data_tools,service_mcp_artifacts,service_mcp_tasks}.go`，`doc/project/08_entry_opt_web_rpc.md`，`bandoc/{en-US,zh-CN}/advanced/mcp.md` |
| `84aea2f` 实盘端 | `web/live/mcp_{diagnostics,diagnostics_test,tools,tools_test,writes}.go`，`web/live/service_reads.go`，`doc/project/08_entry_opt_web_rpc.md` |

## 验证

- `TMPDIR=/private/tmp go build ./...` 通过。
- `TMPDIR=/private/tmp go test ./web/... ./scripts -count=1 -timeout 120s` 通过。覆盖 stdio 和 Streamable HTTP、只读权限及会话隔离、任务重试与断线恢复、progress 通知、资源读取和路径穿越、构建参数注入、批次原子拒绝、快照脱敏、事件分页和实盘账户隔离。
- `TMPDIR=/private/tmp go vet ./web/mcp ./web/dev ./web/live` 与 `git diff --check` 通过。
- `web/ui` 的 `npm run build` 通过，`npm run check` 为 0 错误、28 条警告。`node --test $(rg --files scripts src -g '*.test.mjs') scripts/series-values.test.ts` 共 59 项通过。扩大到未改动的 `scripts/timezone.test.ts` 时，Node 直接执行遇到无扩展名的导入，补充临时解析钩子后还有一项使用的 `klinecharts.FormatDateType` 运行时值为 `undefined`。前端源码无改动。

## 性能说明

按任务约定，Web 控制面与文档改动免跑 `d3fda2b` 对照门禁。

- `web/mcp` 的鉴权、JSON 编解码、资源解析和进度通知只在协议请求或浏览器工具调用中运行。
- `web/dev` 的任务表触发器只随 SQLite 开发任务的状态或进度写入执行。等待与轮询在 MCP 请求内读取该表。批次和重跑在开发调度器入口复用原子进程命令，报告读取在请求中消费现有产物。回测、优化计算与核心产物写入路径维持原实现。
- `web/live` 的诊断在请求中读取已有账户状态、订单记录和审计，事件记录、审计刷盘、撮合和下单路径未改动。既有写工具继续通过 `RemoteCommandService`。
- `doc/project` 和 `bandoc` 仅变更文档，依赖库无改动。

## 未完成、偏离与风险

- 兼容性验证使用仓库测试和固定版本 Go MCP 客户端。Claude Code、Codex、Cursor 生产配置与真实交易所未联调。实盘 MCP 测试覆盖事件链缺失和账户隔离，未通过 MCP 验证有持久执行账本的真实订单事件。
- 异常退出可能保留下载任务最后写入的 `running` 状态。当前任务表没有可判断其他宿主是否仍在执行该下载的所有权信息。旧任务缺少历史更新时间时可返回 `null`。
- 独立网关由 A3 交付。若部署侧把外部流量代理到本机回环端口，代理需保留 `Forwarded`、`X-Forwarded-For` 或 `X-Real-IP`，以使用远程只读会话。
