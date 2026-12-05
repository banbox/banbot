# u2-task-center 交付结果

## 完成项

- 开发端任务中心统一展示 SQLite 中的下载、归档导入、构建、回测和优化任务，按类型及状态筛选并按 ID 翻页。复制链接可在同一工作区重开任务。详情包含输入、状态、进度、失败、日志或阶段事件，以及可用的报告、试验、二进制或本地数据入口。
- 浏览器确认下载或导入后返回持久任务 ID，MCP 下载的幂等重放继续返回同一 ID。下载和导入报告执行阶段及已接收 K 线行数。取消按钮仅在服务端确认可取消时出现，继续使用已有研究子进程取消服务，维护取消传给当前实例的执行器。
- 数据区段和优化试验沿用现有回测草稿入口，保留来源标识和时间窗。已完成的时序回测可用保存的策略与数据配置进入优化草稿，携带可用的修订及输入标识。新优化草稿脱敏，提交时由服务端按来源和原位置恢复保留的凭据占位符。模拟部署占位链接携带回测 ID 进入静态部署说明，交给 u3 接续。
- 新路由经过开发端监听及 Basic Auth 边界，任务和产物查询固定在服务的数据目录。新增接口无实盘写操作。没有依赖版本或路径覆盖变更。

## 改动文件

| 范围 | 文件 |
| --- | --- |
| 任务中心与构建 | `web/dev/task_center{,_test}.go`、`task_build.go`、`api_dev.go`、`common.go`、`service_editor.go`、`service_cancel.go`、`runtime.go` |
| 数据维护 | `web/dev/{data_tools,download_task}{,_test}.go`、`service_data_tools.go`、`mcp_data.go`、`entry/runtime_web.go`、`orm/{kdata,kline_runtime,tools}.go`、`orm/{kdata_archive,tools_transfer}_test.go` |
| 研究交接 | `web/dev/research_draft{,_test}.go`、`web/dev/optimize.go`、`web/ui/src/lib/backtest/research.{ts,test.mjs}`、`web/ui/src/lib/optimize/{api.ts,TrialReport.svelte}` |
| 开发端界面 | `web/ui/src/routes/(dev)/` 下的任务中心、布局、数据入口、回测详情和新建页、优化页，`web/ui/src/lib/dev/DrawerDataTools.svelte`、中英文消息与导航测试 |
| 文档 | `doc/project/{02_data_storage,08_entry_opt_web_rpc,README}.md`、`bandoc/{zh-CN,en-US}/api/web.md` |

## 验证

- `TMPDIR=/private/tmp go build ./...`、`TMPDIR=/private/tmp go test ./web/... ./orm ./entry` 通过。新增覆盖包括工作区和鉴权边界、分页、日志脱敏与路径穿越、构建参数注入和产物替换、维护计数、取消、幂等及草稿输入身份。任务、维护和研究草稿的定向 `go test -race` 通过。
- `npm run build` 通过，`npm run check` 为 0 错误、14 条既有警告。相关 Node 测试 7 项通过。额外的时区套件使用临时模块解析器运行，4 项通过，图表测试因 `klinecharts` 的 `FormatDateType.XAxis` 缺失失败，已在未改动的 `002cc8a` 复现。
- Chrome 用生产静态资源和本地 API 样例验证 390 px 英文下载详情、复制链接、取消及取消按钮消失，中文失败详情和不存在 ID 的错误态。两种语言的实测页面宽度均为 390 px。真实交易所、真实行情和 QuestDB 服务联调尚未执行。

## 性能

使用 `python3 scripts/perf/compare.py /Volumes/Ti600/qnt/banbot/.worktrees/perf-base . --out <目录>`，基线为 `d3fda2b`，每项七对样本。报告位于本机 `/private/tmp/banbot-u2-task-center-perf-01/comparison.md`、`/private/tmp/banbot-u2-task-center-perf-final/comparison.md`。额外以未改动的 `002cc8a` 为候选进行对照，见 `/private/tmp/banbot-u2-task-center-perf-control/comparison.md`。

| 比较 | 时序回测墙钟 | 因子回放墙钟 | 无订阅实盘每 bar | 实盘订阅每 bar | 门禁 |
| --- | ---: | ---: | ---: | ---: | --- |
| 首轮候选 | -1.14% | -6.34% | +1.70% | +9.10% | FAIL，订阅项 MAD 5.90% |
| 未改动起点 | -5.66% | -39.97% | 见原始报告 | -2.79% | UNSTABLE |
| 最新候选 | -15.83% | -12.81% | -7.82% | -34.34% | UNSTABLE，最大可比中位数增幅 +3.10% |

首轮与最新候选的时序回测、因子回放和纸面实盘九项产物均与基线一致。订阅项的超限未复现，计时波动仍阻止稳定门禁通过，不能据此宣告达标。

- 任务查询、日志读取、构建和草稿仅从开发端 API 或构建入口触发。回测错误日志使用子进程退出后已有的命令输出。
- `entry/runtime_web.go` 的阶段和计数由显式开发维护执行器注册。ORM 在历史下载批次和归档导入批次使用任务上下文与计数，逐 bar/tick、撮合、下单和回测循环没有新增回调或写盘。QuestDB 下载取消后，潜在未完成写入保留恢复标记。

## 偏离与风险

- 性能未达标项是采样稳定性。最新候选无可复现的超过 5% 的中位数回退，保留维护实现。稳定性能验收需在低负载环境重测。
- 计数表示存储接受的 K 线行，包含覆盖写入。取消保留已经写入的数据，可等待在途请求、存储写入或归档校验返回。服务异常退出后的任务可查询，但不自动续跑。
- 历史任务可能缺少阶段、计数或日志。构建历史只覆盖新登记的构建，原位置二进制被替换后旧任务的下载入口失效。
- 草稿引用可用的策略和数据身份，实际运行继续使用当前策略二进制与数据源。草稿不归档行情或还原旧版二进制。模拟盘部署由 u3 接续。
