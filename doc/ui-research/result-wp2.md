# WP2 优化工作台

## 完成项

- 开发端顶栏开放 `/optimize`。可从当前配置或 YAML 快照提交时序策略优化，设置采样器、范围、网格、轮数、策略并发与选参目标，并查看进度或取消任务。
- CLI 子进程为每次工作台试验写入结构化结果，保留原有日志与回测明细。页面支持排序、过滤、试验明细和双参数热力图，可区分未采样、失败和零成交。
- 滚动模式展示训练、测试区间和实际入选参数，分别显示当窗新增成交数与累计测试指标。

## 改动文件

- 优化输出与测试：`opt/hyper_opt.go`、`opt/common.go`、`opt/web_trials.go`、`opt/web_trials_test.go`。
- 开发端 API、进程管理与测试：`web/dev/optimize.go`、`web/dev/optimize_worker.go`、`web/dev/optimize_process_{unix,other}.go`、`web/dev/optimize_test.go`，以及 `web/dev/api_dev.go` 的注册调用。
- UI：`web/ui/src/routes/(dev)/optimize/+page.svelte`、`web/ui/src/lib/optimize/api.ts`、开发端菜单和中英文消息。
- 文档：`doc/project/08_entry_opt_web_rpc.md` §2.2、§2.3.1、§4.5，`doc/usage.md` 及 `bandoc` 中英文超参优化指南。

## 验证

- `go build ./...` 通过。首次执行时并行开发端文件存在编译错误，最终复跑通过。
- `go test ./opt ./web/dev` 及 WP2 专项测试通过。覆盖网格枚举、参数约束、失败与无成交试验、进度读取、幂等提交、排队与运行取消、路径和符号链接约束。
- `env TMPDIR=/private/tmp go test ./entry` 通过。默认临时目录运行时，部分因子测试的来源路径断言受 macOS 路径别名影响。
- `npm run check` 报 14 个错误，来自共享 K 线组件以及生成的 Paraglide 代码，包括 `papaparse` 与 `async_hooks` 类型缺失。WP2 文件没有诊断。
- Chrome 以本地模拟 API 验证提交、进度、取消、热力图四种状态和明细跳转，并检查响应式布局。

## 偏离与未验证

- 优化队列复用回测并发名额和 WP1 的取消状态。为适配回测调度器分两步检查与预留名额的行为，优化调度独立启动并保留一个名额给回测。优化取消单独终止进程树。
- `opt/common.go` 含滚动产物路径选择钩子，工作台任务写入独立目录。滚动指标保留引擎的累计口径。
- 浏览器验证使用模拟 API，尚未连接真实行情库跑完一次 Web 优化并逐条核对 CLI 与页面的试验行数。
