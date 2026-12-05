# WP3 实盘写操作与审计

## 完成项

- B1 订单页按策略任务发起市价或限价入场，可附止损。确认页显示账户、品种、周期、策略、方向和金额。请求经 `StratJob.OpenOrder` 和账户订单管理器提交。
- B2 策略任务可暂停和恢复新入场。参数按策略声明校验，经 `OnPostApi` 应用，策略确认后刷新显示值。
- B3 配置页可暂停账户入场 1 至 168 小时，或恢复入场。配置文件以脱敏只读视图展示。
- B4 远程命令审计按节点写入 JSONL，并在 `/dash/audit` 按当前账户查询，可筛选来源、操作者和动作。新增写路由要求账户管理员角色，统一执行幂等、限频和只读校验。

## 改动文件

- 后端 `biz/remote_command.go`、`biz/remote_command_enter.go`、`biz/remote_command_job.go`、`biz/remote_audit.go`、`web/live/ops_api.go`，在共享的 `web/live/biz.go` 追加路由注册。
- 测试 `biz/remote_ops_test.go`、`web/live/ops_api_test.go`。
- 前端 `web/ui/src/lib/dash/ops.ts`，以及 `web/ui/src/routes/dash/{order,strat_job,setting,audit}/+page.svelte`。在仪表盘布局和中英文消息文件追加入口及文案。
- 项目文档 `doc/project/05_biz_orders_live.md`、`doc/project/08_entry_opt_web_rpc.md`。

## 验证

- `go build ./...` 通过。
- `go test ./biz ./web/live -run 'TestRemote|TestLiveOps|TestFactorOnlyRuntimeAllRegisteredGetRoutesSurvive' -count=1` 通过。覆盖四个新动作的并发重复、同键异参、限频、只读拒绝及 HTTP 鉴权和账户隔离，并验证审计可重新打开查询。
- 在临时工作目录执行 `npm run build` 通过。重新生成翻译后，`npm run check` 仍有 14 个错误，位于生成的 Paraglide 服务端代码及既有 K 线组件。WP3 文件无诊断错误。

## 实现边界

- 账户入场开关是已核实可热生效的运行时设置。YAML 键在线修改未实现。策略参数编辑要求策略回调明确确认，任务暂停仅控制新入场，已有挂单和退出继续按原流程处理。
- 测试验证了相同幂等键只向订单管理器提交一次。真实交易所成交和浏览器实盘联调未执行。
- 优化工作台、execution/Hub 状态页和 MCP/Agent 属相邻工作包，由各自会话维护。
