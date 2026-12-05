# WP6 开发端 MCP

## 完成项

- `banbot mcp` 提供 stdio。`banbot web --mcp` 提供 Streamable HTTP，默认监听 `127.0.0.1:8001/api/mcp`，复用开发 Web 的 Basic Auth。官方 Go SDK 与备选 `mark3labs/mcp-go` 的 Fiber 验证均能打开 SSE 流，但断开后处理器均未及时退出，因此采用原生 `net/http` 监听器。
- 工具注册表提供 JSON Schema、参数校验、调用权限和结构化响应。策略源码保存和构建由 `--mcp-write` 开启，源码路径校验覆盖父目录穿越和符号链接逃逸。
- 接入策略目录和参数定义、回测预检、提交、任务和报告查询、订单和日志分页、品种和时序查询、数据覆盖、K 线下载、知识库与配置字段 schema。回测和下载复用 Web 服务及 `ormu.Task`。相同幂等键和参数返回原任务 ID，参数变化返回冲突。时序分页保留自定义字段和 NULL。

## 改动文件

- MCP 核心与传输测试位于 `web/mcp/`，开发工具、服务及测试位于 `web/dev/mcp_*.go` 和 `web/dev/service_*.go`。原 Web 处理器由 `api_dev.go`、`preflight.go`、`data_tools.go` 调用共用服务。
- CLI 和监听装配位于 `entry/{mcp,main,common}.go`、`web/dev/{main,common}.go`。时序共用读取位于 `web/base/{api_kline,service_series}.go`。SDK 依赖位于 `go.mod` 和 `go.sum`。
- 项目文档更新 `doc/project/08_entry_opt_web_rpc.md` 与模块地图。中英文接入页位于 `bandoc/{zh-CN,en-US}/advanced/mcp.md`，并加入对应侧栏。

## 验证

- `go build ./...`、`go run . mcp --help`、`git diff --check` 通过。
- `TMPDIR=/private/tmp go test ./web/mcp ./web/base ./web/dev ./entry ./scripts -count=1 -timeout 120s` 通过。首次运行中入口测试的路径断言受 macOS `/var` 与 `/private/var` 影响，使用规范化临时目录后通过。测试覆盖协议往返、鉴权和工具过滤、回测与下载幂等、路径约束与时序值序列化。
- `web/ui` 的 `npm run check` 报 14 个错误和 15 个警告，涉及 Paraglide 生成文件及 K 线等界面模块。WP6 无前端源码改动。

## 未完成与偏离

- WP1、WP2 合入后的第二批注册项仍待集成，包括 `cancel_task`、`compare_backtests`、`submit_optimize`、`get_optimize_trials`。`list_skills` / `get_skill` 依赖 WP8 的内容与读取层。实盘远程动作、优化引擎和页面、执行状态及浏览器 Agent 由各自工作包负责。
- 策略参数工具覆盖已注册时序策略的参数定义。因子策略的运行参数由预检返回相应的配置解析信息。stdio 提交的任务执行依赖启动它的 Banbot 进程，因此客户端需要在任务结束前保持该进程运行。
