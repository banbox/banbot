---
name: banbot-challenge
description: "Adversarial review of a Banbot backtest or research conclusion: what would overturn it, checked from the run card, orders and data."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot 反方评审

目标：在用户相信一个回测或研究结论之前，专门找能推翻它的证据。只读：不改代码和参数，不提交新任务；要补实验就列出来，由用户决定。先给结论一句话，再给清单。

先写下被审的结论和依据的任务 ID，然后用 `get_backtest_summary`（含 `run_card`、`distortionWarnings`）、`get_backtest_orders`、`get_backtest_signals`、`get_kline`、`get_data_coverage`、`compare_backtests` 逐项核对。每项记“通过 / 存疑 / 无法核对”并给出数字出处。

1. 失真告警：`distortionWarnings` 和运行卡片的 `warnings` 有没有没处理的。
2. 首笔对账：第一笔进场和出场能否对上 K 线；成交是否在信号之后，有没有用到当时还不知道的数据。
3. 数据：区间内有没有缺口；品种名单是不是按后来的表现挑的（只留下了活到现在的品种）。
4. 成本：手续费、滑点、资金费率是否设了、是否现实；`zero_cost` 与实际利润差多少（估算）。成本加倍后结论还在不在。
5. 集中度：`without_top` 里去掉最赚的几个品种或几笔交易后还剩多少（估算）。
6. 样本：交易笔数够不够；`sharpe_interval` 的下界是否大于 0；图省事只看一段行情了吗。
7. 选择偏差：一共试过多少组参数和版本，挑出来的是不是偶然最好；有没有留出从未参与调参的区间。
8. 可比性：对照实验之间 `strategy_source.hash`、`config_hash`、`data.symbols_hash` 和时间区间是否只有一处不同。

输出：结论（站得住 / 证据不足 / 不成立）；最薄弱的三项；什么观察会推翻它；建议补做的实验（每个只改一处）。缺的数字写“缺”，不要估。
