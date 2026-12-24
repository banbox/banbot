---
name: banbot-paper-graduation
description: "Read-only checklist of whether a Banbot paper (dry_run) robot has proven enough; it reports and never starts, stops or promotes anything."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot live tools come from a `banbot-live-<name>` server and fleet tools from `banbot-fleet`. If they are not available, follow the banbot-onboarding and banbot-connect skills. Every write follows banbot-risk-confirm; real-account approvals are made by the human in the dashboard.

# Banbot 模拟盘毕业清单

目标：核对一个模拟盘（`dry_run`）跑得是否够扎实。本清单只读取和汇报：不启动、不停止、不改动任何机器人或部署，不切换账户或环境，不提交任何任务或申请。是否进入下一步由用户自己决定和操作（见 `banbot-deploy-check`）。

开始前问清：看哪台机器人和账户、对照哪次回测（任务 ID）、用户要求的最短运行天数和最少成交笔数。没有给出就问，不自己定门槛。

逐项记“通过 / 未过 / 无法核对”，每项写明数据来自哪个工具、什么时间：

1. 身份：`get_bot_info` 确认在运行且是模拟盘；不是就停下说明。
2. 时长与样本：`get_performance`、`list_orders` 看覆盖天数和成交笔数是否达到用户的门槛。
3. 首笔对账：最早的进出场订单用 `get_order_detail`、`get_order_lifecycle`、`get_kline` 核对价格、时间、数量、手续费。
4. 与回测一致：`list_backtests`、`get_backtest_summary` 取同策略同周期，比较信号数量、成交价偏差、费用和回撤。
5. 订单与对账：`get_exec_status` 无 unknown；没有长期未成交、被拒绝或缺止损的订单。
6. 稳定性：`tail_log` 无反复出现的错误；`query_audit` 无异常的远程操作。
7. 风控与告警：`get_risk_summary`、`get_kill_switch`、`get_notification_status` 显示限额已设、告警能送达。

输出：一张清单、未过和无法核对的项及各自的下一步、什么情况会推翻“可以进入下一步”的判断。读不到的数据写“读不到”，不当 0，不替用户勾选。
