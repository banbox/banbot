---
name: banbot-router
description: "Choose the right Banbot server and tools (research, live, fleet) for the user's intent when several are connected."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot 路由：该用哪个 server 和工具

先判断用户想做什么，再选 server；不要让用户操心 server 名。

1. 按意图分流。回测、数据、策略、优化、因子、写脚本 → 研究端 `banbot-research`（工具描述带 [research]）。订单、持仓、余额、风险、日志、开关交易、平仓 → 实盘端 `banbot-live-<名称>`（工具描述带 [live]）。多个机器人合在一起看、跨机器人比较、全局风险 → `banbot-fleet`（先 `list_nodes`，再用 `get_fleet_overview`、`get_fleet_risk`、`list_fleet_orders`，工具不存在就退回逐个实盘端读取）。
2. 同时挂了多个 server 时：用工具所属 server 名和描述里的 [research]/[live] 区分；不确定就先问用户“你说的是哪台机器人”，不要猜。多台实盘用名称区分，写操作前必须复述是哪一台、哪个账户（见 `banbot-risk-confirm`）。
3. 读写判断：只读工具可以直接用；任何会改东西的工具（提交回测、下载数据、保存策略、启停脚本、开关交易、平仓、开仓、改参数）先走 `banbot-risk-confirm`。
4. 常用选择：回测先 `backtest_preflight` 再 `submit_backtest`（`banbot-research`）；参数搜索 `submit_optimize`（`banbot-optimize`）；今日是否正常 `get_exec_status`、`get_risk_summary`（`banbot-daily-check`）；订单复盘 `list_orders`、`get_trade_diagnostics`（`banbot-review`）；写脚本 `script_run`（`banbot-script-write`）。
5. 工具返回的错误带 `next` 字段时照它做；返回 `confirmation_required` 时按 `banbot-risk-confirm` 第 4 步。
6. 工具缺失时不要硬试：告诉用户“这台机器人当前没开放这个能力”，说明原因（档位不够、没连上、版本较旧），并指向 `banbot-connect`。
7. 同一问题涉及研究与实盘（如“回测结果和实盘差多少”）：两端各读一次，只读汇总，再做对比（`banbot-review`）。
