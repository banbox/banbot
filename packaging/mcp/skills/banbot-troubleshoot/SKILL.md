---
name: banbot-troubleshoot
description: "Decision tree for Banbot connection, permission, data, build, reconciliation and kill-switch problems."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot 排障决策树

先说一句“我来查，大概 xx 的问题”，再按下面逐项排除。每一步只改一处。错误带 `next` 字段时先照它做。

1. 工具一个都没有：客户端没重启 → 重启；没配置 → `banbot-connect`；`./bot mcp doctor` 报错按提示。
2. 401：令牌或密码不对/过期。让用户回“连接 AI”页重新生成一句话；不要尝试读用户令牌文件。403：权限档位不够或账户没授权，只读用户无法写；告诉用户需要哪一档、去哪里改，不替他改。
3. Origin 被拒：浏览器类请求带 Origin 会被 MCP 端口拒绝，这是正常的保护，用 AI 客户端的 stdio/HTTP 配置而不是网页直连。
4. 连不上/端口：确认进程在跑、端口没被占（研究 HTTP 默认 8001，实盘用 dashboard 配置的端口）、地址是 `127.0.0.1`；远程必须经 HTTPS 代理。
5. 令牌过期：同第 2 项；配对码一次性，失效重新生成。
6. 策略列表为空：用了没编入策略的可执行文件，或 `--project-dir` 错。让用户在策略项目里重新编译，用同一个二进制重装；`doctor --strategy <名>` 核对。
7. 数据缺口：`get_data_coverage` 找缺口范围，建议 `submit_data_download`（先按 `banbot-risk-confirm`），完成后用 `get_task` 确认，再重跑。
8. 构建失败：`build` 的报错原文给用户一句话解释，定位到文件行；改源码前读 `get_strategy_source`，保存要带原摘要，保存与构建都需要开启写权限。
9. 对账 unknown：交易所数据暂时读不到或订单状态未知，多半是网络或限流；先等一两分钟重读，不要重复下单；持续存在就让用户到 dashboard 看对账页，必要时人工核对交易所，不要自行平仓补单。
10. 熔断触发：先停，告知“紧急停止已开启，原因 xxx”（`get_kill_switch`），不要自行解除；原因排除后由用户在 dashboard 解除。
11. 限流/幂等冲突：等待后重试；`conflict` 表示同 key 参数不同，换新 key 并重新复述。
12. 都不行：给用户一份简短摘要（现象、已排除项、日志要点），建议提供 `tail_log` 片段求助，注意不含令牌。
