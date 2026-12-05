# U5 因子与组合研究工作台

分支 `codex/u5-factor-workbench`，起点 `002cc8a`。功能提交为 `8e4dba3` 和 `782a729`。

## 完成项

- 开发端「因子研究」支持 YAML 导入、表单编辑、原稿回写和下载。表单覆盖因子定义、表达式及组合构造器、模式、数量和多空名义额。未编辑节点保留未知键、注释和原有嵌套位置。需要改动锚点或别名时可编辑完整 YAML。
- 表达式预览复用 `factor/expr` 与 `runner.CompileDefinition`，展示编译诊断、输入、输出、代码与 schema 版本、计划哈希、预热与保留预算，以及研究执行模式。组合预算来自草稿的同一策略表单。
- `--factor-research` 启用从开发端提交归档研究。所有工作台接口要求开发端 Basic Auth，启动请求校验浏览器来源。固定参数子进程使用独立目录和默认研究账户，归档限定在 `BanDataDir/factor-archives`。任务结果可用 ID 重开，按类别浏览标签清单、IC、Rank IC、五分位收益、组合与 panel。
- 回测报告显示实际读取的结果来源，旧报告的缺失字段明确标记。优化试验展示训练区间、参数及结果来源，有唯一匹配的滚动记录时显示对应测试窗口及跳过状态。普通独立回测的回放区间仍显示在运行输入中。

## 改动文件

- `web/dev/factor_workbench_{draft,research,test}.go` 实现草稿、预览、归档任务及测试。`web/dev/{api_dev,common,main,runtime}.go` 接入路由及开发端开关。
- `web/ui/src/routes/(dev)/factor/+page.svelte`、开发端布局、`web/ui/src/lib/factor/` 和中英文消息提供表单、任务轮询、产物查看及导航。
- `web/dev/{service_reports,backtest_provenance_test}.go`、`web/ui/src/lib/backtest/{RunProvenance.svelte,provenance.ts,provenance.test.mjs}`、回测详情、优化页与 `TrialReport.svelte` 展示窗口及来源。
- 同步 `doc/project/07_factor_engine.md`、`doc/project/08_entry_opt_web_rpc.md` 与中英文 `bandoc/*/guide/factor.md`。

## 验证

- `TMPDIR=/private/tmp go build ./...` 通过。`TMPDIR=/private/tmp go test ./web/dev ./entry ./factor/...` 通过，覆盖表达式诊断、未知 YAML 节点、鉴权与来源、路径穿越与符号链接、子进程参数、分页和回测来源。
- `npm run build` 和 `npm run check` 通过，检查结果为 0 错误、14 条警告，工作台与溯源新增文件无诊断。UI 的 59 个 Node 测试通过。
- 使用真实编译二进制按 Web worker 的固定参数和环境跑归档，8 次决策产出 96 行 panel、6 条评估、8 条组合决策、1 个标签定义与非空清单 ID。
- 390 px Chrome 浏览器验证使用模拟 API，覆盖英文表单、运行及结果、YAML 导入导出与中文结果直链。真实归档命令和 HTTP 路由测试分别验证，未在带真实存储的开发端串跑浏览器、HTTP 和 CLI。
- `git diff --check` 通过。

## 性能

- 仅改 `web/` 和文档，按任务约定未运行 `scripts/perf/compare.py`。本任务没有实测 5% 性能差值。
- 表达式编译按 Web 请求触发，YAML 回写只处理提交的草稿。归档快照和输出读取只在 Web 任务生命周期发生，研究计算由受限的独立 CLI 子进程执行。回测与优化窗口及来源来自已保存报告。
- 前端展示、轮询和分页均读取 Web 服务。未改动回测、撮合、实盘、因子计算及产物生成代码，未增加逐 bar/tick 或下单调用点。无 `banta`、`banexg` 或 `go.mod` 改动。

## 边界与风险

- Web 研究仅接收本地归档及受支持的因子定义、组合构造器和资金费口径。存储型研究、自定义 Go 构造器及因子寻优留在工作台范围之外。
- 产物沿用研究 CLI 合同。标签可见性由清单和已成熟标签的评估事件提供，CLI 未序列化逐标的原始标签值。组合决策不代表实盘成交。
- 单实例同时只运行一个任务。归档、输出、时长和保留目录均有限额。子进程错误以脱敏状态返回，详细 CLI 诊断需在本地复现。异常中断的任务显示为未发布结果。
