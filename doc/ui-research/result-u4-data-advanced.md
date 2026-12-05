# u4-data-advanced 交付结果

## 完成项

- `/data` 显示当前数据目录已注册的源、周期、历史可见性与下载能力。覆盖摘要可带标的、周期和区间打开序列页。
- `/data/series` 支持单独查询 schema，也可查看指定 SID 和区间的已覆盖、已确认缺口及未核实区段。K 线以实际物理表提供字段类型和可空性，自定义源采用注册 schema。原值保留自定义字段、空值与 NULL 的区别，以及超出 JavaScript 安全整数范围的整数。
- 支持当前市场的 K 线及符合条件的注册序列下载。提交校验 SID、来源、周期和区间，使用现有下载任务的幂等与并发限制，任务详情可通过 ID 重新打开。
- `/data/diagnostics` 预览派生声明，展示来源腿及字段、对齐与预热、声明身份，以及腿均可解析时的流身份。 `/data/diagnostics/audit` 可按暂存归档文件名或证据时间范围查看类型化刷新审核与资金费审计报告。
- 新路由受开发 Web 鉴权、浏览器来源校验与数据目录边界保护。新增操作限于读取与范围下载，专家维护链接到 CLI 文档。

## 改动文件

- `web/base/service_series_diagnostics{,_test}.go` 负责 schema、原值和持久化覆盖读取。
- `web/dev/data_{series_diagnostics,series_download,derived_diagnostics,audit_reports}{,_test}.go` 实现开发 API、请求边界和回归测试。`web/dev/api_dev.go`、`web/dev/main.go` 接入路由与既有 Basic Auth。
- `web/ui/src/routes/(dev)/data/` 更新数据页与序列页并加入诊断路由。`web/ui/src/lib/netio.ts` 复用原值 JSON 解码器，`web/ui/messages/{en-US,zh-CN}.json` 提供双语文案。
- `doc/project/{02_data_storage,08_entry_opt_web_rpc}.md` 与 `bandoc/{en-US,zh-CN}/guide/bot_usage.md` 同步接口、存储和操作说明。

## 验证

- `go build ./...`、`go vet ./web/base ./web/dev` 与 `git diff --check` 通过。
- `TMPDIR=/private/tmp go test -count=1 ./web/base ./web/dev ./entry ./audit ./derive ./runtimeplan ./scripts` 通过。设置 `BANBOT_TEST_SERIES_DOWNLOAD_PG` 使用本机 PostgreSQL 的独立临时 schema，执行自定义源下载与 K 线诊断集成测试。HTTP 回包验证了扩展列类型、`9007199254740993`、`false`、显式 `null` 和三种覆盖状态。
- 专项 Go 测试覆盖本机访问与远端 Basic Auth、跨来源拒绝、市场和数据目录隔离、路径穿越与注入载荷、输入和扫描限制、下载幂等、派生运行时规则与审计脱敏。
- 使用指向主仓库的 `web/ui/node_modules` 软链。 `npm run build` 通过，`npm run check` 为 0 错误、28 条警告，警告来自原有组件及软链下重复检查。原值和导航 Node 测试 5 项通过。时区 Node 测试通过命令行加载钩子复现 Vite 的模块解析，5 项通过。
- Chrome DevTools 以模拟 API 验证中英文 390 px 视口。目录、序列、派生和审计页的页面宽度均为 390 px。验证了范围跳转、序列大整数和 NULL、已提交任务链接，以及派生和审计的错误或空状态。

## 性能

- 数据目录和诊断在收到开发 HTTP 请求时才读取当前目录或存储，数据读取有时间窗、返回量和超时限制。
- 下载运行于显式提交的后台任务，复用现有数据下载和覆盖更新路径。
- 派生预览只在请求时编译声明并解析标的，审计只在请求时读取既有文件。
- 前端和翻译仅由开发浏览器使用。变更范围为 `web/` 和文档，按任务规则未运行 `scripts/perf/compare.py`。策略运行、下单、撮合和回测循环没有新增调用点，回测产物格式和计算路径无改动。本任务未另做基线产物比对。

## 局限与风险

- 依赖策略 Go 回调的派生声明由编译后的策略程序通过 `internal inspect-data-plan` 检查。浏览器预览接受表达式或 JSON 声明，并使用当前运行时的标的目录。
- 审计页读取管理员放入 `<DataDir>/audit-reports/<ID>.json` 的 CLI 产物，归档筛选使用刷新报告中的暂存归档文件名。报告目录由管理员控制，持有该开发端访问权限的用户可以查看其脱敏报告。
- 内置资金费与替代价格源需要 banexg 提供明确的能力信号，部分仅提供 REST 历史的适配器可能显示为只读。事件序列提供 schema 和原值查询，覆盖页不推断连续缺口。
- QuestDB 诊断覆盖只读取 WAL 已可见的快照。下载完成后不新增写后读判定，也不执行表替换或修复。QuestDB 实例端到端可见性未在本任务实测，数据库集成使用 PostgreSQL。
- 未修改 banexg、banta 或发布版本。下载以 PostgreSQL 集成夹具和浏览器模拟请求验证，未调真实交易所。
