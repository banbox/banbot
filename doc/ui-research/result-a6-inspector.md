# A6 只读定时巡检

## 完成项

- 独立 `banbot inspect --config inspect.yml` 按节点白名单和账户轮询现有只读 GET 接口。`--once` 可生成一批快照。远程使用 HTTPS，字面回环地址可用 HTTP。JWT 从目标指定的环境变量读取，客户端拒绝重定向。
- 结构化检查覆盖行情和策略任务停滞、连续 K 线缺口、对账异常、亏损熔断、非终态订单超时、审计丢弃、日志文件缺失及同机磁盘余量。证据不足单独呈现。
- 常驻模式通过现有 RPC 企业微信和邮件渠道发送异常，带节点、账户、UTC 快照时间和回跳链接。按节点、账户、规则去重，支持重复周期和目标静默截止时间。
- 可选 LLM 摘要默认关闭。启用需要选定模型显式允许外发，发送内容仅含规则代码和计数。规则判定和告警均由程序完成。
- `/dash/inspect` 显示当前节点账户的最新快照，支持中英文、来源回跳、刷新和窄屏。结果 API 复用现有 JWT 和账户角色校验，校验快照账户并限制文件大小。

## 改动文件

| 文件 | 内容 |
| --- | --- |
| `entry/common.go`、`entry/inspect{,_test}.go` | 注册命令，加载独立配置，调用 RPC 和可选模型 |
| `web/inspect/{config,inspect,probes,disk_unix,disk_other}.go`、`web/inspect/{inspect,probes}_test.go` | 目标校验、调度、读取、规则、去重和快照写入 |
| `web/live/{main,status_api,inspect_api,inspect_api_test}.go` | 订单意图观测时间、账户鉴权及快照读取 |
| `web/ui/src/routes/dash/{+layout.svelte,inspect/+page.svelte}`、`web/ui/src/lib/{netio.ts,dash/inspect.ts,dash/inspect.test.mjs}` | 导航、请求绑定、状态和回跳处理 |
| `web/ui/messages/{en-US,zh-CN}.json`、`web/ui/scripts/navigation.test.mjs` | 双语消息与导航测试 |
| `doc/project/{README,08_entry_opt_web_rpc}.md`、`bandoc/{en-US,zh-CN}/guide/live_trading.md` | 架构、用户配置及部署 |

## 验证

- `TMPDIR=/private/tmp go build ./...` 通过。
- `TMPDIR=/private/tmp go test -count=1 ./web/inspect ./web/live ./entry` 通过。覆盖只读命令入口、规则、缺失证据、鉴权、跨账户、路径穿越、命令注入形式输入、恶意重定向、快照、去重和模型外发开关。
- `TMPDIR=/private/tmp go test -race -count=1 ./web/inspect` 和 `TMPDIR=/private/tmp go vet ./web/inspect ./web/live ./entry` 通过。
- `npm run build` 通过。`npm run check` 为 0 错误，既有 K 线控件和树视图警告共 28 条（含共享依赖路径下的重复项）。
- `node --test scripts/navigation.test.mjs src/lib/dash/*.test.mjs` 通过，21 项。Chrome 在 390 px 模拟视口使用本机仿真接口复核了来源回跳、快照、摘要、加载、中文空状态、读取失败及未登记账户，页面无横向溢出。
- `git diff --check` 通过。

## 性能

按计划中仅涉及 Web、独立命令和文档的豁免，未执行基于 `d3fda2b` 的 `compare.py`，也未测量百分比差异或对照回测产物。

- `entry` 只注册独立命令。轮询、规则、磁盘检查、报告写入、RPC 与模型调用只在用户显式启动的巡检进程内运行。
- 实盘 Web 的 `observed_at_ms` 仅在既有执行状态请求构造响应时读取。新增报告端点仅在经鉴权的 GET 请求中读取快照。
- 仪表盘在打开巡检页、切换目标或手动刷新时读取报告。回测、实盘策略、撮合、提交订单、存储兼容和时序 `Values` 路径均无改动。
- 只读轮询会使用机器人现有读接口和共享数据库资源。单批串行，节点、时序查询的数量和请求超时均有上限。

## 限制与风险

- 远程节点没有既有磁盘余量接口。磁盘检查仅支持同机字面回环目标，并需配置 Linux 或 macOS 上的目录。远程结果页需要按节点部署专用共享结果目录，仪表盘服务须能读取 `0600` 的快照文件。
- 连续 K 线缺口需配置品种 SID、周期与可见性宽限。非连续交易日历没有缺口判定。无执行账本或缺字段的节点可能无法判定订单、策略、对账和熔断。订单年龄按行情观测时间估算，长期挂单也可能触发。日志探针判断文件是否可读和是否缺失。
- 去重在进程内，重启可重新告警。现有 RPC 会话异步发送，`--once` 只发布快照。Telegram 渠道启动时会注册控制处理器，因此巡检服务仅接受企业微信和邮件配置。
- 通知、模型服务和仪表盘使用本地测试和模拟数据验证，未向真实渠道投递、调用外部模型或连接实盘账户。没有修改 banta、banexg、版本号或依赖替换。
