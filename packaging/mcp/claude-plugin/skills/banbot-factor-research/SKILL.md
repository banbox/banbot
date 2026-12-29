---
name: banbot-factor-research
description: "Research Banbot factor and statistical-arbitrage strategies: data, preflight, backtests, interpretation and robustness."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot 因子研究

面向不熟悉因子的用户：先说“我会先找出有预测力的指标，再看组合后能不能赚钱”。

1. 读知识：`get_kb` 取 `factor`（必要时 `statarb`）；用 `list_strategies`、`get_strategy_params` 看已有因子策略与参数。
2. 数据：`get_data_coverage`、`get_series_schema` 确认品种、周期、字段；自定义字段可能为 NULL，不当 0。数据缺口先补（`submit_data_download`，按 `banbot-risk-confirm`）。
3. 预检：`backtest_preflight` 校验因子配置、预热和成本假设；有问题逐条解释并修正。
4. 回测：`submit_backtest` 带新的 `idempotency_key`，`get_task` 轮询，`get_backtest_summary` 读结果。
5. 解释结果：用大白话说明“收益来自哪些因子/品种，回撤多大，换手多高”；不只看总收益。多个版本用 `compare_backtests`。
6. 稳健性：留一段没参与调参的最新数据做检验；换成本、品种、时间窗都看一遍；参数搜索见 `banbot-optimize`。
7. 报告前按 `banbot-research` 的结果核对规则做：缺市场、区间或成本先问；首笔进出场对账；差结果照报，不自行改参数重跑；对照实验每次只改一处；结论写明什么会推翻它。
8. 上线前走 `banbot-challenge` 和 `banbot-deploy-check`。
