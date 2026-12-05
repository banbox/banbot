# WP13 Hub 与因子只读状态

## 完成项

- `/dash/exec` 展示持久化 Hub 账本的 sender 所在进程 PID、最近成功对账时间，以及最近一次亏损熔断的触发时间、暂停截止时间、亏损窗口和权益跌幅。当前对账状态与历史成功记录分别展示。
- `/dash/factor` 通过 Hub 订单桥读取最近已接受计划的目标与账本虚拟持仓，沿用策略、品种和 SID 对齐及字符串步数。真实零值保留，缺少实际持仓证据时差值为空。两个页面说明 Hub 机器人的私有交易所数据范围。
- 新 Hub RPC 只读账本和保存的熔断检查点。缺少新 RPC 的旧 Hub 仍可提供既有账本和恢复状态。

## 改动文件

- Hub 只读导出、传输及测试位于 `execution/dashboard_status.go`、`execution/hub_rpc.go`、`execution/dashboard_status_test.go`。
- HTTP 读接口和测试位于 `web/live/{status_api,factor_api}.go` 与对应的 `*_test.go`。
- 页面位于 `web/ui/src/routes/dash/{exec,factor}/+page.svelte`。中英文消息文件追加执行状态文案。
- 项目文档更新 `doc/project/{06_execution,07_factor_engine,08_entry_opt_web_rpc,README}.md`。

## 验证

- `TMPDIR=/private/tmp go test -p 1 ./execution -count=1 -timeout=120s` 通过。覆盖 Hub RPC 只读熔断记录、空计划、未注册账户，以及读取前后账本检查点一致。
- `TMPDIR=/private/tmp go build ./...` 与 `TMPDIR=/private/tmp go test -p 1 ./execution ./web/live -count=1 -timeout=120s` 中的 `web/live` 被工作区内的 `web/mcp/stateless.go:11` 阻塞。调用 `r.server(level)` 缺少新增的 `bool` 参数。因子接口、旧 Hub 回退、对账和冻结的 HTTP 回归用例等待该编译问题解除。
- 隔离前端生成目录执行 `npm run build`。Svelte 编译完成，`/dash/log` 使用了预渲染不可读的 `url.searchParams`，`/data/download` 出现 `TypeError: (void 0) is not a function`，全量构建失败。`npm run check` 报 52 个包外错误和 16 条警告，执行页和因子页无诊断。
- `node --test src/lib/results/report.test.mjs src/lib/dash/log-tail.test.mjs` 的 14 项测试通过。`git diff --check` 通过。

## 未完成与实现边界

- 对账沿用快照前最多 64 条已提交事件的查找范围。失败尝试没有提交为对账事件，因此历史时间只代表已确认的成功。
- 熔断检查点仅保存最近一次触发。多次熔断历史需要可回读的事件记录，当前页面只展示已保存的最近一次。
- 仅绑定 `HubAccountReader` 的因子专用机器人只开放余额读取。该路径补齐目标和执行详情需要在 `biz` 增加账户级只读转发。组合 builder 的配对成员与内部状态也需要独立的只读快照。页面对这些缺失状态显示空值或不可用。
- 验证使用本地账本及前端构建，真实 Hub 与交易账户尚未联调。
