# WP5 因子策略视图

## 完成项

- 统一回测报告可逐页定位再平衡决策，并显示目标权重或分配值、对应接受事件、因子快照和配置来源。读取截断的 `events.jsonl` 时保留可读记录。快照无法归属单一计划时提示该情况，因子值保留 JSON 类型和 `Validity`。
- 新增账户鉴权下的 `GET /api/bot/factor_state` 和 `/dash/factor`。内嵌 execution 状态按策略、品种、SID 对齐最新计划中的目标步数和策略虚拟持仓，展示差值与可确认的再平衡时间。时序-only 测试运行时返回 `enabled: false`，菜单据此隐藏。

## 改动文件

- 开发端 `web/dev/unified_backtest_report.go`、`unified_backtest_timeline_test.go`，以及 `api_dev.go` 的注册调用。
- 实盘端 `web/live/factor_api.go`、`factor_api_test.go`，以及 `biz.go` 的注册调用。
- 前端 `web/ui/src/lib/results/` 下的 `UnifiedReport.svelte`、`FactorTimeline.svelte`、`report.ts`、`report.test.mjs`、`api.ts`、`live-api.ts`，以及 `routes/dash/factor/+page.svelte`、实盘布局的菜单项和双语 messages。
- 项目文档 `doc/project/07_factor_engine.md`、`doc/project/08_entry_opt_web_rpc.md`。

## 验证结果

- `go build ./...` 通过。首次构建遇到并行 MCP 代码的编译错误，后续原命令重跑通过。
- `go test ./web/dev ./web/live -run 'Factor|Unified' -count=1 -timeout=90s` 通过。
- `go test ./web/dev ./web/live -run 'FactorTimeline|FactorState' -count=1 -timeout=90s` 通过。
- `node --test src/lib/results/report.test.mjs` 通过，12 项。
- `npm run check` 仍有范围外错误，涉及 Paraglide 生成代码、K 线类型和其它工作包的实盘文案。修复后的检查未报告 WP5 错误。
- 共享工作区的 `npm run build` 在 SvelteKit 路由分析阶段缺少 `.svelte-kit/output/server/index.js`。独立生成目录中的同一构建命令通过，静态预览的 `/dash/factor` 和 `/backtest/item` 均返回 HTTP 200。

## 未完成与偏离

- WP5 文件范围内可用的账本查询缺少 Hub 当前目标和策略内部的统计套利配对状态。页面对缺失值显示不可用。完整支持需接入因子实盘启动入口的只读事件或状态输出。
- 最新账户计划未包含可识别的因子决策时，再平衡时间为空。未连接真实实盘账户验证页面。
- 前端工具在共享工作区自动生成了 `web/ui/project.inlang/.gitignore` 变化。
- 共享路由、菜单和双语文案按 WP5 小范围追加。远程命令、优化、execution 状态及 MCP/Agent 的实现由其 proposal 工作包负责。
