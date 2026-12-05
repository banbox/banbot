# WP7 实盘 MCP

## 完成项

- 实盘 API 同端口开放 `/api/mcp`，默认关闭。每次请求复用 JWT、用户 IP 和账户校验，工具发现与调用按全局和用户权限取较低者。
- 接入 10 个读工具和 6 个写工具。读操作复用仪表盘查询和时序读取服务，配置只展示允许公开的运行字段，时序保留自定义字段和 NULL。
- 写工具要求幂等键。未确认调用只返回账户、订单数及名义金额预览。显式确认后调用共享远程命令服务，沿用限频、幂等、拒绝和审计流程。

## 改动文件

- `web/live/{mcp_auth,mcp_tools,mcp_writes,service_reads,mcp_tools_test}.go`，及 `web/live/{auth,biz,main}.go` 的鉴权、共用查询与挂载接线。
- `web/mcp/stateless.go`、`config/types.go`、`doc/config.yml`，以及 `doc/project/{01_foundation,05_biz_orders_live,08_entry_opt_web_rpc}.md`。

## 测试结果

- `go build ./...` 通过。
- `TMPDIR=/private/tmp go test ./config ./biz ./web/base ./web/mcp ./web/live ./entry ./scripts -count=1 -timeout=120s` 通过。专项用例覆盖 SDK 协议往返、默认关闭、JWT 和账户隔离、权限过滤、预览无写入、幂等重试、限频、审计及只读拒绝。
- `web/ui` 的 `npm run build` 在隔离生成目录通过，保留现有构建警告。共享工作区首轮 Go 检查遇到并行 WP8 的编译错误，后续重跑已通过。

## 未完成点

- 实盘 MCP 使用无会话 JSON 响应，无 SSE 和 stdio。预览提供估算，人工确认由客户端完成，后续执行按当时状态重新校验。
- 平仓沿用现有远程命令的幂等结果规则。部分失败后的重试行为仍由该服务决定。未连接真实交易账户联调。
