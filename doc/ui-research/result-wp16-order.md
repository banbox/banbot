# WP16 订单生命周期与平仓预览

## 完成项

- 实盘机器人订单与时序回测订单共用生命周期表，列出创建、入场与出场信号、委托、累计成交、止损止盈及平仓原因。展示已记录的标签、数量、成交均价和保护价格。已知时间可点击并定位到对应周期的 K 线，同根 K 线合并显示多个事件标签。
- 交易所订单与持仓页签复用账户凭据探测。Hub 模式展示凭据位于账户所有者的说明，页签不发起私有交易所数据查询。
- 单笔和全部平仓先查询 `GET /api/bot/close_preview`，展示当前账户、标的、方向、待平数量、名义金额及预计盈亏。机器人订单使用剩余持仓与当前可用行情，交易所持仓按待平比例折算。预览失败或无目标时禁用确认。确认仍沿用原平仓端点。

## 改动文件

- 实盘只读接口 `web/live/order_api.go`、专项测试 `web/live/order_api_test.go`，以及 `web/live/biz.go` 的路由注册。
- 共用订单详情 `web/ui/src/lib/order/{InOutOrderDetail,OrderLifecycle,OrderEventChart}.svelte` 和 `lifecycle.ts`、`lifecycle.test.mjs`。
- 实盘订单页 `web/ui/src/routes/dash/order/+page.svelte`、回测详情页 `web/ui/src/routes/(dev)/backtest/item/+page.svelte` 的订单详情入口及两份语言文件。
- 项目文档 `doc/project/08_entry_opt_web_rpc.md` 的订单详情与平仓预览小节。

## 验证

- `go build ./...` 与 `TMPDIR=/private/tmp go test ./web/live ./web/dev ./biz -count=1 -timeout=120s` 已执行。`web/live` 与 `biz` 测试通过。全量构建与 `web/dev` 测试受并行 MCP 改动阻塞，`web/dev/mcp_tools.go:222` 引用未定义的 `ctx`。
- `TMPDIR=/private/tmp go test ./web/live -run 'TestOrderClosePreview|TestLiveOpsAuthenticationAndAccountRoles' -count=1 -timeout=60s` 通过。覆盖 JWT、跨账户拒绝、单笔与全部目标、终态过滤、部分数量与多空方向、缺失字段及已知零盈亏。
- `node --test src/lib/order/lifecycle.test.mjs` 通过，4 项。覆盖缺失信号时刻、无成交记录、保护价、回测出场时间覆盖和行情缺口。
- Chrome 模拟验证了 Hub 凭据提示、事件时间对应的图表加载和预览确认。确认前平仓请求为 0，确认后为 1。
- 隔离副本的 `npm run build` 曾通过。最新副本受并行新增的回测研究筛选代码影响，`/backtest/item/` 预渲染因 `startMS` 在声明前被访问而失败。该副本的 `npm run check` 报告 16 个范围外错误。
- `git diff --check` 通过。

## 数据边界

- 订单字段未提供独立入场信号时刻、实际交易所发单确认或逐笔成交序列。下单列显示委托创建记录。回测出场时间被成交覆盖时，相应的信号和下单时间留空。保护单仅展示现有状态与保留的原值，缺少修改时刻和完整历史。补齐这些事件需要订单或执行层产生可关联的独立记录。
- 盈亏使用预览时的可用行情或交易所未实现盈亏。缺少行情、估值参数或仓位字段时保留空值。预览与提交之间，持仓及行情仍可能变化。真实行情和交易所成交未联调。
