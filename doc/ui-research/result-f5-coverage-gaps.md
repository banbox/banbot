# f5 UI 覆盖复核与补缺

分支 `codex/f5-coverage-gaps` 从第二轮集成提交 `90fe496` 开始。分支和集成 worktree 均缺少已跟踪的 `result-integrate2.md`，复核使用本机集成报告草稿 `/private/tmp/banbot-integrate2.BMTZz5/result-integrate2.draft.md`，再以 Cobra、配置、HTTP/MCP 注册及实际 Svelte 调用核查覆盖状态。

## 完成项

- [覆盖矩阵](ui-coverage.md) 按内置 CLI、配置项、开发/实盘 HTTP、开发/实盘/网关 MCP 核查页面落点，标出部分覆盖、服务端专用入口和运维边界。
- 开发端数据菜单、命令面板可打开「导出时序数据」。已有时序查询页也可直接下载 CSV。文件包含当前查询投影及返回行，达到行数上限时页面提示，并保留缺失、NULL、空字符串及大整数的区别。导出不接收服务器路径或命令参数。
- 仪表盘「执行」显示所选机器人的软件版本。双语命令面板可用「版本」或 `Version` 检索执行页。节点、账户或令牌变更会清理过期结果。版本只包含该进程的软件标识，沿用现有 JWT 读取。

## 改动文件

| 文件 | 内容 |
| --- | --- |
| `web/ui/src/routes/(dev)/data/series/+page.svelte`、`web/ui/src/lib/series/export.ts`、`export.test.mjs` | 序列 CSV 入口、序列化和边界测试。 |
| `web/ui/src/routes/dash/exec/+page.svelte`、`bot-version.ts`、`bot-version.test.mjs` | 版本读视图、读取及切换隔离测试。 |
| `web/ui/src/routes/(dev)/+layout.svelte`、`web/ui/src/lib/palette/catalog.ts`、`web/ui/messages/{en-US,zh-CN}.json`、`web/ui/scripts/navigation.test.mjs` | 导航、双语命令检索及词表测试。 |
| `doc/project/08_entry_opt_web_rpc.md`、`bandoc/{en-US,zh-CN}/advanced/kline_tools.md`、`doc/ui-research/{ui-coverage,result-f5-coverage-gaps}.md` | 当前实现、用户操作方式、覆盖矩阵与交付证据。 |

## 验证

- `TMPDIR=/private/tmp go build ./...` 和 `TMPDIR=/private/tmp go vet ./entry ./web/...` 通过。
- `TMPDIR=/private/tmp go test ./entry ./web/dev ./web/live ./web/base ./web/mcp/...` 复跑通过。第一次运行 `entry` 的 `TestFactorLegacySDKDelayedQuotesAllowFreshEntryAndExplicitExit` 在清理临时目录时报告目录非空，单测和整组重跑通过。
- 前端生产构建通过。`npm run check` 为 0 错误、14 条既有警告。相关 Node 测试扩展到所有 `.test.mjs` 和时序值测试，共 128 项通过。CSV 测试验证带公式前缀、引号、逗号、换行和路径片段的业务文本仍作为数据导出。
- Chrome 在 390 × 844 下分别运行英文和简体中文独立会话。实际点击开发导航和命令面板，验证加载、行数上限、空状态、失败和禁用状态，下载 CSV 并逐字节比对。仪表盘通过搜索进入执行页，验证当前账户的版本标签、值及切换账户后的不可用状态。两页均检查页面级横向溢出。使用生产静态构建及本机隔离 HTTP 夹具，未连接真实交易账户。证据见 `/private/tmp/banbot-f5-browser/smoke.log` 和同目录各语言的 CSV、执行页截图。

## 性能

- 时序 CSV 在点击后用浏览器内存中的查询结果生成，最大 1,000 行，无额外服务端查询、文件写入或子进程。
- 执行页只在已登录且所选机器人/账户/令牌作用域变化时发起一次已有版本读取。服务端返回进程软件版本字符串，无存储、撮合、下单或策略调度依赖。
- 导航和命令面板是前端本地目录与匹配逻辑。文档及测试不进入运行路径。
- 变更限于 `web/ui` 与文档。按单任务约定未运行 `d3fda2b` 性能门禁，也未重跑核心产物比对。无依赖库改动。

## 保留项与风险

- 选择保留 CLI 的批量压缩与复权导出、归档生成、ZIP/tick 入库、全量校验、任意文件研究批处理、交易日历与守护进程管理。界面覆盖现有任务、数据诊断和已有证据。全量 K 线校验现有入口会扫描完整范围，未提供可供交互请求使用的可取消区间契约。修复类操作不新增页面入口。
- 真仓部署自动启动、多节点汇总、因子寻优、非数值网格以及 [第二轮排除项](plan-v2.md) 保留原边界。通知测试、审批对账和任务进程恢复由并行任务处理。
- CSV 受当前查询范围、投影和行数边界约束。旧浏览器若不能无损解析大整数会沿用现有序列读取失败提示。真实节点、私人交易所数据和模型联调未纳入本任务点测。
