# WP4 实盘实时推送与状态页

## 完成项

- 增加账户鉴权的事件 WebSocket，支持订单、余额、任务、日志和执行五个主题。浏览器支持断线重连、重连后刷新、连接不可用时轮询。订单和执行使用 2 秒刷新提示，余额与任务使用 6 秒提示，日志按文件变化提示。
- 总览展示进程、行情新鲜度、执行连通、对账四项状态。新增执行和风控页及对应只读账户接口，未知数据保留空值。
- 内嵌、Hub 和 dry_run 复用运行时与账本查询。内嵌快照读取已保存的对账和熔断证据。

## 改动文件

- Go：`web/live/events_ws.go`、`status_api.go` 及各自测试，`web/live/biz.go`、`web/live/main.go` 的接线，`execution/dashboard_status.go` 及其测试。
- Web：`web/ui/src/lib/dash/events.ts`，`web/ui/src/routes/dash/` 下的布局、`board`、`exec`、`risk` 页面，`web/ui/messages/` 中英文消息。
- 文档：`doc/project/` 的 `05_biz_orders_live.md`、`06_execution.md`、`08_entry_opt_web_rpc.md`。

## 验证

- `go build ./...` 与 `go test -p 1 ./web/live ./execution -timeout 120s` 通过。覆盖 WebSocket 鉴权、订阅、断开后重新连接、服务关停，三种运行时形态、行情独立停滞、风险空值和只读快照。
- `npm run build` 通过。`npm run check` 报告 14 个 WP4 范围外的错误，包括生成的 Paraglide Node 类型、K 线和其它页面的类型问题。WP4 页面和事件客户端没有诊断。
- 本地 Vite 的总览、执行、风控三条路由均返回 HTTP 200。

## 未完成与偏离

- 订单页订阅按 proposal §5.2 留到 WP3 合入后的第二批，因此本次未验证成交后订单页自动更新。任务页与日志页尚未消费对应主题。Hub 无凭据说明显示在执行页，原交易所订单、流水及下载页面未接入。总览状态链接通往日志页和执行页，未实现预设筛选。
- 当前 Hub RPC 提供恢复阶段与账户账本，未提供远端 sender PID、带时间的对账结果和只读熔断历史。仅绑定 `HubAccountReader` 的机器人只显示账户余额类指标。缺少证据的字段保留未知。
- 推送使用周期性刷新提示，未接入交易生命周期的逐笔事件。完成了本地路由冒烟与内存／临时账本验证，未连接真实交易账户验证。
