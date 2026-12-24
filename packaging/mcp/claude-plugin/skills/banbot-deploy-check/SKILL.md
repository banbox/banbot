---
name: banbot-deploy-check
description: "Checklist for taking a Banbot strategy from backtest to dry_run to a real account, including enabling real-account actions safely."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot 上线检查：回测 → 模拟盘 → 真实账户

先对用户说结论：“上线要走三道关，默认只会开到模拟盘，真实账户要你亲手打开。”

1. 回测关（研究端）：策略和参数确定；成本（手续费、滑点、资金费率）已计；样本外窗口表现可接受；交易次数足够；最大回撤用户能接受。数据覆盖完整。用 `banbot-challenge` 过一遍反方清单。未过就回 `banbot-research`/`banbot-optimize`。
2. 模拟盘关：用 `dry_run` 账户跑至少 1–2 周，每天按 `banbot-daily-check` 巡检；对比模拟盘与回测（`banbot-review`）：成交价、滑点、信号数量大体一致；无持续报错、对账无 unknown。逐项核对用 `banbot-paper-graduation`。
3. 真实账户前检查：API 密钥权限只开交易、不开提现；资金只放能承受损失的部分；设好单笔上限、总敞口上限、日亏损上限（建议从小额起步，例如计划资金的 5%–10%）；确认通知渠道能收到告警；知道紧急停止在哪里。
4. 开启真实账户操作（由用户本人完成，你不代做）：真实账户的 AI 写操作默认关闭。用户在实盘配置里设置 `api_server.mcp.allow_real_account: true`，重启机器人；令牌档位按需选“操作”或“交易”，从“操作”开始；重新生成连接。向用户讲清楚：审批规则还须带齐真实账户限额；打开后 AI 申请的下单和策略改动仍要在 dashboard 逐笔审批（管理员批准过预授权的脚本在限额内自行下单）。“连接 AI”生成的连接代表管理员本人，它提出的交易申请会被拒绝，提交申请要用没有 `admin`、`operate`、`trade` 角色的账号。
5. 首次小额：只允许一个品种、最小数量；每一步按 `banbot-risk-confirm`；观察一个完整交易周期再放大。
6. 回退：随时可用紧急停止（熔断）；或把 `allow_real_account` 改回 false 并重启。写进检查结论里让用户记住。
7. 输出清单：每项 通过/未过/待用户确认，未过项给出下一步。不要替用户勾选“通过”。
