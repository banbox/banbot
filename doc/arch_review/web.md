# web/ 架构评审（只读）

## 状态总览

状态口径：已完成 / 部分完成 / 未做（未排期或进行中，写明原因）/ 不做（有意决策）。波次与分支见 [progress.md](progress.md)，目标态与现状见 [../architecture.md](../architecture.md)。

| 编号 | 状态 | 波次 / 分支 | 说明 |
|---|---|---|---|
| WEB-1 | 已完成 | W2-WEBOP、W3-WEB、W4-WEB、W7-WEBPKG | `web/op` Operation 层生成 Fiber/MCP/OpenAPI；仍有 3 处直接 `mcp.Register` |
| WEB-2 | 已完成 | W2-WEBOP | 删除 `CallFiber` |
| WEB-3 | 已完成 | W4-WEB、W7-WEBPKG、W10-WEBFIN | 业务迁入 `web/workspace/*`（含 btops、devapi、devws、httpguard、access），`web/dev` 非测试代码 8141 → 约 4050 行（每包 ≤1000，全树 ≤5000，`TestWebAdapterPackagesStaySmall` 守护） |
| WEB-4 | 已完成 | W2-WEBOP | 统一 `APIError` |
| WEB-5 | 已完成 | W1-WEB、W2-WEBOP、W10-WEBFIN | CSRF/同源已修复；`op.Fiber` 对未给 Principal 的 >Read 操作挂载即 panic；逐路由审计表见 doc/project/08，`TestLiveRoutes*`/`TestDevRoutes*` 遍历已注册路由断言未登录、无授权账户、低权限均被拒；审计发现并修复 CSV 上传对只读角色开放 |
| WEB-6 | 已完成 | W2-WEBOP | OpenAPI 3.1 与 `api.gen.ts` 由 Operation 生成（`web/opgen`） |
| WEB-7 | 已完成 | W1-WEB、W3-WEB | 分页上限、`bt_tasks` 读 card.json、统一游标分页 |
| WEB-8 | 已完成 | W1-WEB | 以指针为键的 `sync.Map` 改为实例字段 |
| WEB-9 | 已完成 | W1-WEB、W3-WEB | `wshub.Hub[K]`：每客户端有界队列与写协程 |
| WEB-10 | 已完成 | W7-WEBPKG | 按领域分包 |
| WEB-11 | 已完成 | W3-WEB、W4-WEB、W7-WEBPKG | MCP 工具迁入 Operation，gateway 名单由 Exposure 派生 |
| WEB-12 | 已完成 | W2-WEBOP … W10-WEBFIN | `VerifyArg` 删除；文件/HTML 流式路由、K 线 `order_excursion`、CSV 列表与数据读取均为 `op.Operation`（`op.Reply`）；仍手写的仅 WebSocket 升级、multipart 上传、`strat_call` 自由 JSON 体与 Agent SSE |

范围：`web/` Go 代码约 46.5k 行（非测试约 36k；dev 22.7k、live 12.4k、mcp 4.5k、scriptmcp 2.1k、base 2.1k、agent 1.4k）。`go build ./...` 通过。
按最新口径：不受兼容、历史包袱和改动大小约束，只看理想终态。硬约束保留：banbot 内不写交易所专有逻辑、状态显式依赖、性能损失 ≤10%（目标 ≤5%，争取有收益）。

## 总体判断

当前 web 层是三套并行的入口：
- HTTP 入口：dev 约 90 条路由、live 约 130 个 `Get("`/`Post("` 调用点（含重复注册）。
- MCP 入口：约 124 个工具注册点。
- OpenAPI：手写，只覆盖 3 个接口。

三套入口没有共同的“操作”抽象。每条查询要写一遍 handler 的参数解析（`VerifyArg` + `c.Query`）、一遍 MCP 的 args 结构体和校验、一遍手写文档。
live 侧为了省事，让 MCP 通过伪造 HTTP 请求回调 REST handler。
dev 侧的 `service_*.go` 是好的方向，但只覆盖了一部分。

目标终态：**一份 Go 操作定义（Operation）作为唯一事实源**。入参和出参是带 tag 的 Go 结构体，另带 权限级别/幂等/分页/只读 元数据。从它生成：
1. fiber 路由适配器；
2. MCP 工具（InputSchema 由 `jsonschema` 反射得到，现已在用）；
3. OpenAPI 3.1 文档；
4. TS 类型/客户端（供 `web/ui`）。

---

## WEB-1 [P0] 缺少统一的 Operation 层：同一查询被 HTTP / MCP / OpenAPI 各实现一遍

**证据**
- `dev/mcp_kline.go:34-50` 与 `live/mcp_kline.go:24-40`：`get_kline` 的参数校验逐行复制（符号长度、timeframe 正则 `mcpKlineTF` / `liveTimeframe`、`from<=0||to<=from`、`TFToSecSafe`、1500 根上限）。常量也各自定义（`mcpKlineMaxBars` / `liveKlineMaxBars`），报错文案里的“1500”在 live 侧是写死的字面量。
- `dev/connect_api.go` 与 `live/connect_api.go` 同名同职责，diff 约 334 行。`palette.go` 约 272 行差异，`script_api.go` 约 143 行差异。`agent_api`、`mcp_script`、`mcp_coverage`、`openapi` 在 dev/live 各有一份。
- MCP 工具 124 个注册点，每个都有独立的 args 结构体和手写校验（`liveToolError("validation", …)` / `mcpError(…)`）。HTTP 的 `VerifyArg` 校验 dev 39 处、live 15 处，两套错误模型。
- 前端 `web/ui/src/lib` 有 303 个手写 `export interface/type`，与 Go 的 `json:"…"` 标签（dev+live 共 1052 处）无机器校验。

**问题**
- 校验规则和字段名会漂移：同一个 timeframe 在 dev/live/MCP 可能有不同的接受范围。
- 每新增一个只读查询要改 3~5 处，并且文档（OpenAPI、tool description、TS 类型）靠人工同步。
- 错误形态不统一（见 WEB-4）。

**建议方案**
1. 新增 `web/op`（或 `web/contract`）包：
   ```go
   type Op[In, Out any] struct{ Name, Summary string; Level mcp.Level; Idem bool; Handle func(ctx, Deps, In) (Out, error) }
   ```
   `In` 用 struct tag：`json`（MCP/body）、`query`、`validate`（沿用 go-playground）、`jsonschema`（说明）。
2. 提供三个适配器：`op.Fiber(op)`、`op.MCP(reg, op)`、`op.OpenAPI(ops...)`。MCP 用已有的 `jsonschema-go` 从 `In` 反射出 InputSchema，OpenAPI 用同一棵 schema 树输出 3.1 版文档。
3. 共享校验放进 `In.Validate()` 或 validator 自定义 tag（`tf`、`symbol`、`range_bars=1500`），dev/live 引用同一个。
4. 先迁移重复最严重的一批：kline、symbols、series、diagnostics、connect、palette、script、agent，再迁移 dev 的 `bt_*` 读接口。
5. TS 侧由 `go generate` 产出 `web/ui/src/lib/api.gen.ts`（类型 + 轻量 fetch 客户端），CI 里 diff 校验。

**终态**：一个读接口 = 一个函数 + 一个入参结构体 + 一个出参结构体，HTTP、MCP、OpenAPI、TS 类型自动同步。

**收益**：dev+live 重复代码预计减少 3~5k 行；契约漂移归零；新增接口成本降到约 1/3。
**性能影响**：中性。反射 schema 在启动时一次生成，请求路径只多一次函数调用，≈0%。
**风险/工作量**：L（建议分批，按路由组迁移，每批可独立验证）。

---

## WEB-2 [P0] live 的 MCP 通过“伪造 HTTP 请求”回调 REST handler（CallFiber）

**证据**
- `mcp/fiberbridge.go:35-110`：每次工具调用 `fiber.New(...)`（新建完整 fiber app）、构造 `http.Request`、`app.Test(req,-1)`、读响应、`json.Unmarshal` 成 `any`，之后 MCP 框架再 marshal 一次。共 37 处引用（live `mcp_*.go`、`callREST`）。
- 私有 app 使用默认 `encoding/json` 编码（正式服务用 `utils.Marshal`），且自带一个只认 `fiber.Error` 的 ErrorHandler。`base.ErrHandler` 里把 `errs.Error` 映射成 400（`CodeParamInvalid` / `ErrBadConfig` / `Invalid*`）的逻辑以及 dev/live 的 `errHandler`（`CodeNotSupport` → 400）都没有走到。同一个业务错误经 REST 是 400，经 MCP 会变成 500 `request failed` 或透传 `err.Error()`，错误分类不一致。
- 响应上限 512KB（`BridgeMaxBytes`）是在读完整个 body 之后才判定，handler 已经把结果全部生成了。
- 参数通过 `url.Values.Encode()` 编码再由 `QueryParser` 解码：`int64` 毫秒、切片等类型往返转换。

**问题**：多余的编解码往返；错误语义分叉；伪造请求的方式把业务逻辑绑死在 HTTP 上下文（`c.Locals`、`c.Get("X-Account")`），MCP 的账户身份靠 `Locals`/Header 伪造注入。

**建议方案**：落地 WEB-1 后，handler 变成 `Handle(ctx, deps, in) (out, err)` 的纯函数，MCP 和 fiber 都直接调用。`CallFiber` 删除。账户身份用 `Principal{User, Account, Level}` 放在 `ctx`（现在 live 已有 `liveMCPIdentityKey`，统一为一个类型即可）。

**终态**：MCP 与 REST 共享函数调用和错误映射，零“伪 HTTP”开销。

**收益**：每次 MCP 调用少一次 `fiber.New` + 完整 HTTP 往返 + 一次 JSON 反序列化/再序列化（粗估单次 100~300µs，且 GC 压力下降）；错误语义一致。
**性能影响**：正向收益（MCP 属非热路径，主要是正确性）。
**风险/工作量**：M（依赖 WEB-1，可在迁移每个工具时顺手完成）。

---

## WEB-3 [P0] dev 的 `web/dev` 是 22.7k 行的“业务 + 适配”混合体，调度/子进程/报告解析本应在 opt/biz/orm

**证据**
- `dev/common.go`（895 行）：`executeBtTask`、`runBtCommand`、`startBtTaskScheduler`、`collectBtResults`、`collectBtTask`、报告目录解析（`taskReportDirs`、`resolveReportRoot`）。
- `dev/service_mcp_artifacts.go`（799 行）：SQL 事务提交、批量去重、`os.Root` 文件读取。
- `dev/api_dev.go`（1603 行）：路由与业务混杂，例如 `getSymbolData` 直接取 `QuerySeries`，再逐行手工 `OpenValue()/HighValue()…` 拼成 `[][]float64`，`getSymbolInfo` 直接开连接。
- 其他大文件：`bt_ext.go` 735、`service_setup_config.go` 656、`deploy_package.go` 598、`script_task.go` 568、`factor_workbench_research.go` 562、`optimize.go` 555。
- `web/dev` 引用 91 个包、`web/live` 83 个，说明它们直接依赖大量内部包。
- 前缀 `service_*.go` 的服务层只有一部分，仍然绑定在 `*DevServer` 上，而不是独立可测的服务。

**问题**：任务调度、报告收集、配置合并等业务逻辑与 HTTP/MCP 适配耦合，只能通过 `DevServer` 整体测试。CLI（`entry`）、MCP stdio、Web 要复用时只能走 `DevServer`。

**建议方案**
- 拆出 `workspace`（或 `opt/task`）包，承载：任务中心（SQLite 任务表、状态机、恢复 `task_recovery`）、回测子进程调度、报告读取（`unified_backtest_report`、`report_snapshot`、`order_lifecycle_report`、`backtest_signals/logs`）、artifact 批处理、部署包构建（`deploy_*`）、setup/config 编辑。
- `web/dev` 只保留：认证/同源中间件、`op` 适配器、WebSocket 推送、静态资源。预估 `web/dev` 降到 ≤5k 行。
- `getSymbolData` 类的“DataSeries → 数组”转换放到 `orm`/`data` 提供的 view 函数；保持 `DataSeries.Values map[string]any` 作为运行时模型（AGENTS 要求），只在边界做视图投影，不引入 typed OHLCV 快速路径。

**终态**：`web/dev` ≈ 薄适配层；业务在可单测的 `workspace` 包，被 Web、MCP stdio、CLI 共用。

**收益**：可测性、复用、编译/审查粒度；dev 包的 import 扇出大幅下降。
**性能影响**：中性。
**风险/工作量**：L。

---

## WEB-4 [P1] 错误响应、成功信封在 dev / live / MCP 各异

**证据**
- 成功体：`fiber.Map{"data":…}` dev 51 处、live 8 处、base 4 处；裸 `c.JSON(...)` dev 96、live 80、base 12 处；dev 还有 11 处 `{"msg":…}`、1 处 `{"error":…}`。
- 失败体：`base.ErrHandler` 输出 `text/plain`（`SendString`），MCP 输出 `{error:{code,stage,field,reason}}`，CallFiber 内部又是 `{"error":msg}`。OpenAPI 文档里错误也声明为 `text/plain`（`openapi/openapi.go response(...)`）。
- `fiber.NewError`/`&fiber.Error` 使用 dev 227 处、live 131 处，大量是 `fmt.Errorf` 直接返回 → 500，缺少稳定错误码；前端只能靠文案判断。
- dev 与 live 各有一个 `errHandler` 包装 `base.ErrHandler`，内容相同（`CodeNotSupport` → 400）。

**建议方案**
1. 定义统一 `APIError{Code, Stage, Field, Reason, Status}`（即把 `mcp.ToolError` 提升为 web 层公共类型），`base.ErrHandler` 统一输出 `application/json`：`{"error":{"code","field","message"}}`。
2. 成功体统一为裸对象（或统一 `{data, next_cursor}`）。分页列表统一用 cursor（见 WEB-7）。
3. 业务错误用 `errs.Error` 的 Code 映射到 HTTP 状态和 MCP code 的**单一映射表**；dev/live 共用一个 `errHandler`。
4. OpenAPI 生成时自动带错误 schema。

**终态**：任一入口出同一种错误对象，前端和 Agent 只需一套处理。

**收益**：客户端错误处理简化；可观测性（按 code 统计）。
**性能影响**：中性。
**风险/工作量**：M（破坏性变更，前端同步改）。

---

## WEB-5 [P1] 鉴权与同源（CSRF）防护：路由级零散实现，密码模式反而弱于无密码模式

**证据**
- `dev/main.go:222-232 newDevHTTPApp`：无密码时挂 `webLoopbackOnly`，对所有非读请求和 WebSocket 升级强制 `sameOriginDevRequest`；**设置了密码时**改挂 `cors{AllowOrigins:"*"} + webBasicAuth`，没有全局同源检查。
- 同源检查只在 7 个调用点按需手动调用（`devSameOrigin(c)`、`setupSameOrigin`、`sameOriginDataDiagnostic`），而 dev 有 约 37 个 POST 路由，其中 `file_op`、`save_text`、`build`、`run_backtest`、`data_tools`、`del_bt_reports`、`run_optimize` 等写操作在密码模式下未强制同源。浏览器缓存 Basic 凭据后，跨站请求的防御依赖 Content-Type 解析偶然性，属于“默认不安全、逐路由加固”的模式。
- Basic 用户名固定 `banbot`，与 live 的 JWT + `X-Account` + 角色映射（`wrapAccount`：账户白名单只检查是否在 `accounts` map 中，角色在 MCP 层 `Level` 另有一套）是两套权限模型；live REST 的读/写/交易权限靠各 handler 自己判断，MCP 靠 `mcp.Level`，没有集中的“操作 → 最低角色”表。
- 同一份 `webLoopbackOnly` 有 `isDeployLoopback`，部署包、配对（`mcp/pairing`）各自还有来源校验。

**建议方案**
- 在 `op` 层把 `Level`（Read/Operate/Trade 或 dev 的 Read/Run/Edit）作为操作元数据，适配器统一执行：认证 → 同源（非 GET）→ 权限 → 速率/幂等。这样新增接口默认安全，忘记声明就编译/启动期报错。
- 同源检查改为全局中间件，写请求默认启用，密码模式也同样启用；仅对 `/api/dev/openapi.json` 等显式白名单放行。
- live：账户角色校验集中为 `Principal.Can(account, level)`，`wrapAccount` 的“`accounts` 缺失即放行”（`biz.go:293` 的 `ok` 为 false 时直接放行）改为默认拒绝，显式声明 `AllowAll`。

**终态**：权限是操作的声明式属性，由适配器强制；无“漏挂中间件”这类失败模式。

**收益**：安全一致性；审计面缩小。
**性能影响**：中性（同源检查仅解析头，微秒级）。
**风险/工作量**：M；P1（如果确认密码模式存在 CSRF 暴露面可升 P0，需要用安全测试复核）。

---

## WEB-6 [P1] OpenAPI 手写且覆盖极小；schema 与代码无绑定

**证据**
- `web/openapi` 仅 53 行（`Document/Object/Array/GET`），只有 GET；`live/openapi.go` 仅登记 `version`、`risk_summary` 两个接口；`dev/openapi.go` 86 行，登记 `strategy_catalog`、`series_ranges` 等少数几个。
- `live/openapi.go riskSummarySchema()` 手写 schema，与 `readRiskSummary` 返回的 Go 结构体没有机械绑定。
- 文档声明 OpenAPI 版本 3.0.3，MCP 使用的 `jsonschema-go` 输出的是 2020-12，二者 schema 方言不同，无法复用。

**建议方案**：WEB-1 的 `op` 包同时产出 OpenAPI 3.1（与 JSON Schema 2020-12 对齐，可直接复用 `jsonschema-go` 的反射结果）。dev 和 live 的完整路由都出现在文档中；`go generate` 产出 `openapi.json` 并在 CI 做 diff；删除 `web/openapi` 的手写构造器。

**终态**：OpenAPI = 代码的投影，100% 覆盖，可直接用于生成客户端和 Agent 工具。

**收益**：消除手写文档漂移，同时为 TS 客户端生成提供输入（WEB-1 第 5 步）。
**性能影响**：中性（启动期生成并缓存）。
**风险/工作量**：S~M（依赖 WEB-1）。

---

## WEB-7 [P1] 无界查询与缺失的统一分页

**证据**
- `dev/api_dev.go getSymbolData`（约 1277 行起）：`Limit` 缺省 100，但**没有上限**，调用方可传大值，一次性把 `QuerySeries` 结果全部放进 `[][]float64` 再整体 JSON。
- `live/biz.go` 的订单、收益（`FetchOrders`、`FetchIncomeHistory`）`Limit` 直接透传给交易所调用；日志读取 `Limit` 按字节、`End` 为偏移，分页语义与 `list_orders`（`before_id` + `limit+1` 探测下一页）以及 `script_run` 的 `rows` 偏移游标都不同。
- 分页风格至少 4 种：`before`/`limit`（任务中心）、`before_id`、字节 `end`/`limit`（日志）、`offset`+`next_cursor`（MCP）。
- `dev/api_dev.go getBtTasks` → `appendTaskAssets` → `readAssetLines`：每次列表请求对每个已完成任务**整文件读取 `assets.html` 并字符串截取 `chartData = …` 后解析 JSON**，再降采样到 160 点。N 个任务 = N 次大文件读取+解析。（性能热点 + 用 HTML 当数据源的脆弱性。）

**建议方案**
- `op` 层规定统一分页参数 `{cursor, limit}` 与响应 `{items, next_cursor}`，最大 limit 由操作元数据声明（默认 200），超出直接 400。
- 回测完成时由报告生成方（opt/biz）写出 `card.json`（或把 160 点权益曲线写入任务表的 `info` 列），列表接口只读 SQLite，不读 HTML。
- 序列接口使用列式输出（`{cols:[…], rows:[…]}`）或 `[]float64` 扁平数组，减少 JSON 体积；保持 `DataSeries.Values` 作为 Go 侧模型。

**终态**：所有列表有界、游标统一；任务卡片曲线是预计算数据，列表延迟与任务数量几乎无关。

**收益**：任务列表请求从 O(N×文件大小) 降为一次 SQL；消除内存放大型 DoS。
**性能影响**：正向，估计 `bt_tasks` 在 100+ 任务时显著提速。
**风险/工作量**：M。

---

## WEB-8 [P1] 以指针为键的包级 `sync.Map`：隐藏依赖和泄漏

**证据**
- `dev/mcp_script.go:13 devScriptEnvs sync.Map // *DevServer -> *scriptmcp.Env`
- `dev/connect_api.go:16 connectStores sync.Map // data dir -> *pairing.Store`；`live/connect_api.go:17 liveConnectStores`
- `live/mcp_script.go:12 liveScriptEnvs`（`*apiHandlers`）、`live/mcp_script_preauth.go:73 liveScriptProposals`、`live/mcp_bridge.go:69 liveWriteJournals`（均以 `*apiHandlers` 为键）。
- 另有 `scriptmcp.DevEnv()` 全局安装点（`dev/mcp_script.go scriptmcp.DevEnv()`）、`scriptmcp.SetTaskSubmitter`（全局注册，`dev/script_task.go installScriptTaskSubmitter`）。
- 违反“状态经显式依赖传递”的硬约束；这些 map 永不删除条目，测试里创建大量 `DevServer`/`apiHandlers` 会累积；同一进程内多实例的行为依赖全局表。

**建议方案**：把这些状态变成 `DevServer` / `apiHandlers` 的字段（或 `WebDeps` 的组成部分），在构造函数里初始化；`scriptmcp.Env` 作为构造参数传入；`SetTaskSubmitter`/`DevEnv` 改为 `Env` 的字段。pairing store 同理由构造注入，dev 与 live 共用一个 `ConnectService`（并解决 WEB-1 里 334 行 diff 的重复）。

**终态**：无包级可变状态，实例生命周期内自洽；测试无需清理全局。

**收益**：消除隐式耦合和泄漏，符合 AGENTS 的状态约束。
**性能影响**：中性（甚至省去 `sync.Map` 查找）。
**风险/工作量**：S~M。

---

## WEB-9 [P1] WebSocket 扇出：每条消息 marshal 一次是对的，但发送是单协程串行 + 慢客户端阻塞

**证据**
- `base/ws_hub.go`：`Publish` 持锁拷贝订阅者切片后 `utils.Marshal` 一次（好），入队到容量 64 的 `outgoing`，队满则**整条丢弃**（对所有订阅者）。
- 发送循环是**单个 goroutine** 顺序对每个客户端调用 `c.write`，每次最长 5s 写超时（`SetWriteDeadline(5s)`）。一个慢客户端会阻塞其后所有客户端；`outgoing` 随后被填满，向所有订阅者丢更新（含健康客户端）。
- `Publish` 每次都新建 `[]*WsClient` 切片和 `map[string]interface{}` 外壳。
- live 另有 `events_ws.go`（topics 订阅）和 dev 的 `websocket.go` 构建状态，三套 WS 机制。

**建议方案**
- 每个客户端一个带界队列（如 64 条）+ 独立写协程：`Publish` 对每个订阅者非阻塞入队，队满只丢该客户端（或合并为“最新值”，对 K 线更新语义更合适）；慢连接超时后断开。
- 外壳用预分配的 `[]byte` 拼接（序列化前缀 + `rows` 已序列化数据），避免 map 分配。
- 合并 dev/live/base 的 WS 为一个 `Hub[Topic]` 泛型实现，topic 与消息类型由 `op` 契约声明（同样可生成 TS 类型）。

**终态**：慢消费者互不影响，扇出开销 O(订阅者) 的无阻塞入队。

**收益**：消除队头阻塞和群体丢更新；减少每条消息的分配。
**性能影响**：正向（Publish 在交易事件环路径附近，当前已保证非阻塞；新方案保持非阻塞，并减少分配）。
**风险/工作量**：M。

---

## WEB-10 [P2] 超大文件与文件命名混乱

**证据**：`dev/api_dev.go` 1603（含 25+ 个 handler + 回测配置准备）、`live/biz.go` 1344、`dev/common.go` 895、`live/approval_store.go` 615、`mcp/pairing/store.go` 681。dev 目录 200 多个文件平铺，`mcp_*.go`、`service_*.go`、`deploy_*.go` 混放，`dev/mcp_artifacts.go`、`service_mcp_artifacts.go`、`bt_ext.go` 的分工需要读代码才明白。

**建议方案**：按 WEB-3 拆分后，`web/dev` 与 `web/live` 各按领域分子包（`backtest`、`data`、`deploy`、`setup`、`approval`、`account`）。`live/approval_*`（store、guard、preview、reconcile、dispatch lock 共约 2k 行）应独立成 `approval` 包，不依赖 fiber。

**终态**：每个包 ≤3k 行，目录即领域。
**收益**：可读性、审查。**性能影响**：无。**风险/工作量**：M；P2。

---

## WEB-11 [P2] live 与 dev 的 MCP 注册碎片化

**证据**：dev `mcp_coverage.go` 注册 6 组；`live/mcp_coverage.go` 另一套；`live/mcp_tools.go` 注册函数里夹带 `readonly_inspection` 的长 prompt 文案；`registerLiveRead` 的 args 泛型包装；`mcp/gateway`（`write.go` 的 `writeTools`/`writeReads` 手写字符串清单、`tools.go`）又单独维护一份“网关可见工具”白名单（`mcp/allow_tools.go`）。工具名是字符串，白名单与注册表之间无编译期关联，改名会静默失效。

**建议方案**：Operation 元数据包含 `Exposure{Gateway, Remote, Local}`，网关白名单由注册表过滤生成；prompts 放 `embed` 文件。

**终态**：工具定义、暴露范围、文档同出一处。
**收益**：避免白名单与实现脱节。**性能影响**：无。**风险/工作量**：S；P2。

---

## WEB-12 [P2] dev 里重复的 handler 样板（内联 args struct + `VerifyArg` + `fiber.Map{"data"}`）

**证据**：`getSymbolInfo`、`getSymbolData` 等 handler 在函数体内声明匿名 `type XArgs struct`，`validate:"required"`；dev 39 个、live 15 个 `VerifyArg` 调用，每个 handler 约 15~20 行样板；`dataConnFor` + `defer conn.Release()` 在多个 handler 里重复。

**建议方案**：由 WEB-1 适配器负责解码+校验；连接获取作为 `Deps` 注入（如 `Deps.Data(ctx, sid)` 返回带释放的会话）。

**收益**：每个 handler 减少 10 行样板，约 1~2k 行。**性能影响**：无。**风险/工作量**：随 WEB-1 完成；P2。

---

## 不建议改动

- `web/credential`（52 行）、`mcp/pairing` 的配对协议与 bcrypt/HMAC 凭据生成：小而明确，单一职责，安全实现不要动。
- `live/pow_captcha.go`、`login_guard.go`、`turnstile.go`：登录加固逻辑自洽，已有大量测试，迁移到 `op` 时仅做适配，不重写算法。
- WebSocket 的“监控不得阻塞交易事件循环”的非阻塞策略（`Publish` 的 `select default`）：必须保留，WEB-9 只改变丢弃粒度。
- `DataSeries.Values map[string]any` 作为统一数据载体：AGENTS 要求不得引入 typed OHLCV 快速路径，WEB-3/7 的“视图投影”只在输出边界做。
- `mcp.Registry` 的 Level 机制与 `Result/Source/ToolError` 结构（`mcp/registry.go`）：设计合理，WEB-1/4 是把它上提复用，而不是替换。
- `web/inspect`（约 770 行）与 `web/agent`：体量小且边界清晰，不是首要问题。
- 前端 `web/ui` 的实现本身（仅在 WEB-1 里要求类型生成）。

## 实施顺序建议

1. 先做 WEB-8（状态显式化，S~M）和 WEB-4（错误模型，M），为后续铺路。
2. 引入 `op` 包（WEB-1）+ MCP/Fiber 适配器，迁移 kline/symbols/series 等重复最严重的 8 组接口，同时删除 CallFiber（WEB-2）。
3. 生成 OpenAPI/TS（WEB-6），再把权限/同源声明式化（WEB-5）。
4. 并行做 WEB-7（分页与卡片预计算）和 WEB-9（WS 扇出）。
5. 最后做 WEB-3/10/11 的包拆分。
