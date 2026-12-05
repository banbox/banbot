# f1-notify-test 交付结果

## 完成项

- RPC 同步测试使用当前启动配置中所选账户可见的渠道，向启用的邮件、企业微信和自建 Telegram Bot 渠道发送固定消息。每批共享 8 秒期限，最多同时投递四个渠道。逐渠道返回接受、失败或跳过，错误使用固定原因码。禁用、未知和无法给出接收确认的 Telegram 官方中转渠道跳过。
- `POST /api/bot/settings_notifications_test` 校验 JWT、节点账户、账户管理员权限和 `no_trade`，请求只接收 JSON 幂等键。远程命令服务每操作者每秒最多接受一次新测试，每个进程最多同时执行一批，并审计渠道计数和命令状态。相同请求键可回查进程内结果。接口未注册到 live MCP 或浏览器助手工具清单。
- 仪表盘配置页显示测试按钮和逐渠道结果，支持中英文、加载、空状态与错误状态。切换节点、账户或登录状态时丢弃旧回执，网络异常后的重试复用原幂等键。

## 改动文件

| 范围 | 文件 |
| --- | --- |
| RPC 配置投影和投递 | `rpc/notification_check.go`、`rpc/notification_test_delivery.go`、`rpc/notification_test_delivery_test.go` |
| 远程命令与审计 | `biz/remote_command.go`、`biz/remote_notification_test_action.go`、`biz/remote_audit.go` |
| Web API 及回归 | `web/live/settings_diagnostics.go`、`web/live/settings_diagnostics_test.go` |
| 仪表盘与翻译 | `web/ui/src/routes/dash/setting/{NotificationSettings.svelte,notification-test.ts,notification-test.test.mjs}`、`web/ui/messages/{en-US,zh-CN}.json` |
| 项目和用户文档 | `doc/project/{README,05_biz_orders_live,08_entry_opt_web_rpc}.md`、`bandoc/{en-US,zh-CN}/guide/notifications.md` |

## 测试结果

- `TMPDIR=/private/tmp go build ./...`、`go test ./rpc ./biz ./web/live`、`go vet ./rpc ./biz ./web/live` 和通知相关 RPC、Web 竞态测试通过。
- 本地假 HTTP 和 TLS SMTP 服务验证接受、拒绝、部分投递、超时、异常协议响应和脱敏。Web 用例覆盖无凭据、只读账户、跨节点账户、`no_trade`、非 JSON、路径穿越和命令注入样式输入、幂等重放、限频、审计及 live MCP 工具发现。未连真实渠道。
- `npm run build` 和 `npm run check` 通过。类型检查 0 错误、14 条既有警告。仪表盘与设置目录 33 项 Node 测试通过。Chrome 使用本地假 API 验证中英文 390 px 下的加载、成功、失败、跳过及整页宽度。

## 性能

- RPC 同步投递由设置请求触发，不启动通知会话，也不进入既有异步队列。
- `biz` 的新增命令和审计计数由控制面调用，投递期间不持有远程命令服务的共享互斥锁。实盘逐 bar/tick、撮合、下单及回测循环没有新增调用。
- `web/live` 只新增鉴权 HTTP 路由及按请求的配置投影。`web/ui` 在浏览器处理回执和渲染。文档和测试不进入运行路径。
- 按要求运行 `scripts/perf/compare.py` 对比 `d3fda2b`。首轮七组样本未通过门禁。无订阅实盘 `ns/bar` +28.98%，因子回测墙钟 +21.40%，因子用户 CPU +2.65%，时序墙钟 −2.83%。两个样本组超过负载阈值，多项相对 MAD 超过 5%。时序、因子和模拟实盘的全部 10 项核心产物逐字节一致。原始报告在 `/private/tmp/banbot-f1-notify-perf.5IwQ0H/comparison/`。
- 用干净的任务起点 `90fe496` 做对照时，未改动的起点探针在第 5 组报模拟订单未成交，脚本中止。前四组中，候选的无订阅实盘耗时均低于起点。样本数不足以通过门禁。日志在 `/private/tmp/banbot-f1-notify-control.toOu3H/control/`。
- 以 `d3fda2b` 和最终代码 `64b45fe` 在低负载下配对复测五组，**5% 门禁通过**。无订阅实盘 `ns/bar` −10.65%，时序回测墙钟 −6.65%，因子回测墙钟 +3.11%、用户 CPU +3.47%。可比指标均未超线，10 项核心产物再次逐字节一致。原始报告在 `/private/tmp/banbot-f1-notify-control.toOu3H/repeat/comparison.md`。

## 未完成、偏离与风险

- Telegram 官方中转只提供连接写入结果，测试入口将其标为跳过。成功只代表服务商或 SMTP 服务器接受。若在服务商确认前超时，实际投递可能已发生。
- 幂等沿用远程命令服务的进程内缓存。当前配置快照中的渠道编号用于匹配回执，重启后应刷新设置页。审计沿用现有异步队列及丢弃计数。
- 起点未包含 `doc/ui-research/result-integrate2.md`。遗留项以 `result-u6-run-diagnostics.md` 及方案和验收文档核对。没有改动依赖库、模块替换或版本号。
