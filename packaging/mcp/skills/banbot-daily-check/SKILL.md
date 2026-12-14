---
name: banbot-daily-check
description: "Run the daily Banbot inspection (equity, risk, abnormal orders, reconciliation, logs, data gaps) and write the daily report."
metadata:
  version: "0.2.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot live tools come from a `banbot-live-<name>` server and fleet tools from `banbot-fleet`. If they are not available, follow the banbot-onboarding and banbot-connect skills. Every write follows banbot-risk-confirm; real-account approvals are made by the human in the dashboard.

# Banbot 每日巡检

目标：用 3 分钟告诉用户“今天一切正常/哪里要处理”。只读，不做任何写操作。先给结论一行，再给明细。

1. 连通：实盘端 `get_bot_info`（运行状态、账户）；研究端不需要。多机器人先 `list_nodes`，对每台逐一检查（或用 `get_fleet_overview`）。
2. 权益与风险：`get_balance`、`get_risk_summary`、`get_exec_status`；有熔断工具时读 `get_kill_switch`。记录总权益、杠杆/敞口、是否有风险告警。
3. 异常订单：`list_orders` 找未成交很久、被拒绝、止损缺失的订单；对可疑单用 `get_order_detail`、`get_order_lifecycle` 看经过。
4. 对账与开仓闸门：看 `get_exec_status` 里的对账状态；`entry_gate.allow_open` 为 false 表示新开仓被拒绝（`reasons` 给出原因：操作员关闭、亏损熔断、维持保证金、下单速率熔断），如实告知用户，不替他重新打开；出现 unknown 或差异时按 `banbot-troubleshoot` 处理，不要自行修正。
5. 日志与通知：`tail_log` 读最近错误；`query_audit` 看有无异常的远程操作；`list_operations` 看是否有待审批项（提醒用户去 dashboard 处理）。
6. 数据缺口：研究端 `get_data_coverage` 检查主要品种最近数据是否连续；有缺口只建议下载，下载要按 `banbot-risk-confirm`。
7. 输出日报，模板：
   - 结论：正常 / 需要关注 / 需要立刻处理（一句话）
   - 权益与风险：总权益、较昨日变化、敞口、风险等级
   - 订单：今日新增、成交、异常（带订单号）
   - 对账与日志：是否一致、关键错误
   - 待办：需要用户做的事（最多 3 条，按重要性）
   - 依据：用到的工具与时间戳
8. 不确定的数据明说“读不到”，不要补数；缺失字段不当 0。
