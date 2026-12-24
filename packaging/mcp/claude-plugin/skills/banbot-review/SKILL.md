---
name: banbot-review
description: "Review Banbot trading results: orders, performance, attribution and comparison with backtests."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot live tools come from a `banbot-live-<name>` server and fleet tools from `banbot-fleet`. If they are not available, follow the banbot-onboarding and banbot-connect skills. Every write follows banbot-risk-confirm; real-account approvals are made by the human in the dashboard.

# Banbot 复盘

目标：回答“这段时间赚了还是亏了，为什么，和回测差多少”。先给结论，再给证据。

1. 确定范围：哪台机器人/账户、哪个时间段（Unix 毫秒，向用户展示时说明时区）。范围不清先问。
2. 绩效：`get_performance`（按品种或按日/周/月分组）得到盈亏、胜率、回撤；`list_orders` 取明细，引用订单号。
3. 归因：按品种、方向、时段、策略任务（`list_strat_jobs`）拆分，指出贡献最大和拖累最大的两三项；亏损订单用 `get_trade_diagnostics`、`get_order_lifecycle` 看是信号、滑点、手续费还是止损触发。
4. 与回测对比：研究端 `list_backtests`、`get_backtest_summary` 取同策略同周期回测；用相同口径的成本与周期比较，差异按“手续费/滑点、成交价、样本数、行情阶段”逐项说明。不要把短样本差异说成策略失效。
5. 输出：结论（赚/亏多少，一句话）；三个主要原因；一个建议（继续观察/调参另做回测/暂停需用户决定）。任何建议性的写操作都走 `banbot-risk-confirm`，参数优化走 `banbot-optimize`。
6. 缺失数据、样本不足明确写出，不外推。
7. 回测侧按 `banbot-research` 的结果核对规则读运行卡片（`get_backtest_summary` 的 `run_card`）；结论写明什么会推翻它。
