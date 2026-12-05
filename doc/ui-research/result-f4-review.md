# 第二轮独立审查 `f4-review`

审查区间为 `002cc8a..90fe496`，包含 337 个非 `doc/` 变更文件。按要求重点审查 Web、MCP、部署、审批、资源生命周期和热路径。当前检出与本地 Git 历史中均未找到 `result-integrate2.md`，验收依据使用任务指令、实施方案、覆盖矩阵和各任务结果。

审查结论为 **REQUEST CHANGES**。独立代码审查给出同一结论，架构质疑复核给出 **WATCH**。原 `architect` 角色的模型路由返回 404，随后由原生 `critic` 角色完成架构复核。前端接口和订阅另有独立检查。以下修复已通过本地测试，剩余问题仍影响对完整集成结果的判断。

## 完成项与改动文件

| 提交 | 发现与处理 | 代码与回归测试 |
| --- | --- | --- |
| `e463dbc` | 正常的研究注册表被旧版 `mcp doctor --allow-research-run` 清单拒绝。补齐研究工具和产物查询清单，保留默认只读范围及对编辑权限的拒绝。 | `entry/mcp_doctor.go`、`entry/mcp_stdio_test.go` |
| `e463dbc` | 无效研究配置会进入 Web 的仅设置模式，并可能在关闭时触发空清理函数。stdio 现在以脱敏错误退出，配置恢复留在浏览器入口。 | `entry/common.go`、`entry/mcp.go`、`entry/runtime_web.go`、`entry/runtime_web_test.go` |
| `13875ab` | 无密码 Web 接受非回环请求主机名。现在要求回环主机，移除该模式的通配 CORS，写请求和 WebSocket 握手校验同源。 | `web/dev/main.go`、`main_test.go`、`openapi_test.go` |
| `13875ab` | 通用下载和三个浏览器报告入口曾在路径校验后按文件名另行打开。现在从工作区根逐级打开普通文件，复用现有快照约束。下载与 HTML 响应使用打开的句柄，附件名使用 MIME 编码。 | `web/dev/api_dev.go`、`report_snapshot.go`、`download_file_test.go`、既有 `report_snapshot_test.go` |
| `13875ab` | 重编译后，旧 Web 进程仍可用旧策略注册表生成指向新二进制的部署预览。选项、预检和启动现在绑定到服务启动时的摘要，执行前再验一次。部署等待仪表盘最多 30 秒，超时请求停止，进程退出后持久化失败原因。部署仍使用固定子命令和参数向量，子进程环境沿用服务器白名单。 | `web/dev/deploy_api{,_test}.go`、`deploy_config.go`、`deploy_process{,_output,_storage,_test}.go`、`main.go`、双语 `web/ui/messages/*.json` |
| `ef19a09` | 同一交易对重载区间或周期可复用旧行情回调。重载关闭旧流，历史区间无须保留实时订阅，卸载释放连接、图表及监听器。 | `web/ui/src/lib/kline/Chart.svelte`、`mydatafeed.ts`、`mydatafeed.test.mjs` |

实现文档同步至 [08_entry_opt_web_rpc.md](../project/08_entry_opt_web_rpc.md)。无密码访问和模拟部署行为同步至 `bandoc/{en-US,zh-CN}/api/web.md` 与 `guide/live_trading.md`。改动仅在 `codex/f4-review` 工作树，依赖库、版本和打包版本未改动。

## 验证结果

- `TMPDIR=/private/tmp go build ./...` 与 `go test ./web/... ./entry ./packaging/mcp -count=1` 通过。
- 部署、开发端鉴权、下载与快照、网关、审批和 MCP 启动的定向 `go test -race` 通过。`go test ./biz ./orm` 的远程命令和归档相关定向测试通过。所有 Go 测试使用 `TMPDIR=/private/tmp`。
- `go vet ./entry ./web/dev ./web/live ./web/mcp/...`、`git diff --check` 通过。
- `npm run build` 通过。 `npm run check` 为 0 错误，14 条警告与起点一致。122 项 Node 测试通过。中英文消息文件各有 1,885 个键，集合一致。
- 修复前分别观察到研究诊断拒绝正常注册表、无效配置退出 panic、无密码主机校验缺失、带引号的标准文件名产生无效附件头、部署无限等待及二进制摘要变化未拦截、同交易对重复使用旧行情连接。修复后回归用例通过。文件边界、参数和作用域也由既有路径校验、固定参数及账号测试覆盖。
- 既有网关测试覆盖只读工具清单、凭据和节点到账户授权。机器人端在转发工具执行前复核主体、绑定账户和只读允许列表。静态复核中未发现该网关提供实盘写工具的路径。直接 MCP 写请求仍须通过持久化的审批派发认领与 `RemoteCommandService` 的 `dry_run` 检查。未连接生产账户或执行真实交易。

## 性能说明

- `entry` 变更发生在开发研究进程初始化或 CLI doctor 握手。不会在回测、行情和订单循环中执行。
- `web/dev` 的主机与同源校验发生在开发 HTTP 入口。文件检查只处理用户发起的下载和报告请求。
- 部署摘要在开发服务启动、预检和创建模拟子进程时读取。超时只管理子进程和本机仪表盘探测。
- 图表订阅生命周期变更位于浏览器。前端只刷新订阅，未增加机器人逐 bar/tick 或撮合调用。
- 本任务变更未触及用户指定的热路径包，按任务规则未运行相对 `d3fda2b` 的性能对比。回测核心算法及产物写入路径没有变更，本轮未重新生成产物作逐字节对照。

## 未完成与风险

- **高 | 既有审批锁争用。** 已批准的入场暂停和逐目标平仓在交易侧锁内运行最终检查，检查包含紧急阻断标记的文件查询。慢文件系统可能延迟同锁读写。移出磁盘查询须同时保留紧急封禁的最终检查语义，需与审批工作一同验证。既有审批交付报告中的性能门禁结论仍不确定。见 `biz/remote_command_approval.go`、`web/live/approval.go` 和 [审批性能记录](result-a4-live-approval.md)。
- **高 | 既有网关读请求的资源上界。** 节点并发已设上限，绩效只读查询仍可能在网关超时后继续读取数据库。策略任务查询在持单锁下按任务重复计算计数。调整需沿用已有查询结果和锁语义，并在实盘压力下复测。见 `web/live/mcp_gateway_read.go`、`web/live/service_reads.go`、`orm/ormo/order.go`。
- **中 | 部署剩余窗口。** 摘要可以阻止普通重编译后继续预检，启动仍按路径执行。外部进程在最终摘要检查和进程创建间替换文件依然存在竞态。超时仅请求优雅停止，若子进程不退出，租约保持占用。未用真实 Hub 和行情源重做完整浏览器部署联调。
- **中 | 安装器和代理兼容性。** `mcp install` 的原子替换、备份与锁保护协作的 BanBot 进程，独立编辑器的并发保存仍有冲突窗口。开发同源检查在 TLS 终止代理转发到 HTTP 时可能拒绝合法的 HTTPS Origin，可信代理识别和跨平台安装器事务均未变更。见 `entry/mcp_install.go`、`web/dev/request_origin.go`。
- **并行任务。** 通知测试仍显示不可用。审批中断后的未知回执、占位对账，以及恢复入场时零时间字段省略和原始状态码展示留给审批及 UI 工作。中断的下载和导入仍可能展示为运行中。仅设置模式仍可能尝试连接未注册的开发 WS。双语 390 px 综合流程与发布包交付未在本任务复验。
