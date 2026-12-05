# WP14 逐笔事件推送与平仓重试

## 完成项

- `/api/bot/ws` 按已鉴权的运行时、账户和主题发送订单及余额变动。事件来自本地订单与钱包，以及内嵌和 Hub 时序投影。投影事件按来源 ID、订单和变动类型去重。连接内逐笔事件有递增序号。首连和重连触发 HTTP 快照刷新，客户端忽略重复或旧序号，遇到跳号重新拉取快照。慢订阅积压后断开，重连恢复。
- 保留订单与执行每 2 秒、余额与任务每 6 秒的提示，以及断线轮询。订单页按当前筛选和游标更新，手动查询进行中时等待该查询结束再更新。总览局部更新订单统计和余额，周期统计仍为每 6 秒。
- 同键平仓一旦调用执行器，原始成功数、失败数及错误一并缓存。部分失败和零笔确认的执行错误都走原结果重放，避免把未确认提交再次发出。执行前的订单查找等失败允许同键重试，仍受限频约束。相同键换目标会返回冲突。HTTP 机器人平仓回包保留部分失败计数。

## 改动文件

- 事件来源与测试：`biz/dashboard_events{,_test}.go`、`biz/odmgr.go`、`biz/wallet.go`、`biz/shared_order_mgr.go`、`biz/hub_order_projection{,_test}.go`。
- 事件传输及消费：`web/live/events_ws{,_test}.go`、`web/ui/src/lib/dash/events.ts`、`web/ui/src/lib/dash/events-protocol{.ts,.test.mjs}`、`web/ui/src/routes/dash/{board,order}/+page.svelte`。
- 平仓与测试：`biz/remote_command.go`、`biz/remote_command_closeall_test.go`、`web/live/biz.go` 的平仓回包及 `web/live/remote_close_test.go`。
- 项目文档：`doc/project/{05_biz_orders_live,08_entry_opt_web_rpc,README}.md`。

## 验证

- `TMPDIR=/private/tmp go test ./biz ./web/live -run 'Test(Dashboard|Remote|HubProjectionEventTime|LiveMCP)' -count=1 -timeout=90s` 通过。覆盖账户和运行时隔离、主题过滤、去重、有序通知、积压、Hub ACK 丢失、WebSocket 鉴权及关停、同键平仓和 HTTP 部分失败回执。
- `TMPDIR=/private/tmp go test -p 1 ./biz ./web/live -count=1 -timeout=120s` 通过。
- `node --test web/ui/src/lib/dash/events-protocol.test.mjs web/ui/src/lib/dash/log-tail.test.mjs` 通过，共 5 项。覆盖新旧协议、跳号、重连、重复序号和总览的兜底频率。
- `TMPDIR=/private/tmp go build ./...` 复跑仍被并行修改中的 `web/dev/research_report.go` 阻塞。该文件将标准 `error` 返回值赋给了 `*errs.Error` 变量。
- 在两个隔离的前端源码副本执行 `npm run build`。第一轮完成编译后在 `/dash/log` 和 `/data/download` 预渲染失败。随后用更新后的工作区复跑，阻塞于 `(dev)/data/item/+page.svelte` 的 `{@const}` 放置错误。
- `git diff --check` 通过。

## 边界

- WebSocket 通过快照恢复当前状态，历史逐笔回放需要持久事件存储。因子专用运行时及没有投影事件的来源继续由周期提示覆盖。未连接真实账户联调。
- 幂等结果存于当前服务进程。单笔省略键时由订单 ID 派生，无键全部平仓仍是新命令。执行器只返回汇总，无法判定每个失败项是否曾提交。同键不自动补单，需要续做时先核实仓位和在途委托，再提交新键和明确目标。
