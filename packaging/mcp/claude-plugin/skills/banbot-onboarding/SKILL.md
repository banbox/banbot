---
name: banbot-onboarding
description: "First-time Banbot setup for non-technical users: detect the connection, guide the one-sentence Connect AI flow, then give a read-only demo."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot 首次接入（零基础）

对话对象默认完全不懂技术。先说结论，再说细节；不甩术语；用用户的语言回答。

1. 先检查自己能不能用 Banbot 工具：看工具列表里是否有 `get_kb`、`list_strategies`（研究端，server 名 `banbot-research`）或 `get_bot_info`、`get_risk_summary`（实盘端，server 名 `banbot-live-<名称>`），多机器人网关是 `list_nodes`（server 名 `banbot-fleet`）。任何一个能用，就跳到第 4 步。
2. 一个都没有：告诉用户“还没连上 Banbot，只需要一分钟”，然后引导：打开 Banbot 的 Web 界面（研究）或实盘 dashboard，点右上角“连接 AI”，复制页面上给的那一句话，粘贴到这个对话里发给我，然后按提示重启 AI 客户端。之后的安装由 `banbot-connect` 完成。界面上暂时没有“连接 AI”入口时，改用 `banbot-connect` 里的命令行方式，把命令逐条交给用户执行。
3. 用户贴来那句话后，按 `banbot-connect` 处理。不要自己猜令牌、端口或路径；令牌和配对码只当一次性口令，不在回复里复述，不写进报告。
4. 连接成功后做一次“我能做什么”的只读演示，每步一句话汇报结果，不执行任何写操作：研究端读 `list_strategies` 和 `get_data_coverage` 说明“有哪些策略、数据到哪天”；实盘端读 `get_bot_info`、`get_risk_summary` 说明“机器人是否在运行、风险大不大”；多机器人读 `list_nodes`。
5. 没有交易所 API 密钥也能完成第一次回测，不要为此向用户要密钥（研究端）：`get_onboarding_status` 看还缺什么（数据目录、数据库、行情、策略、首次回测），缺什么补什么 → `list_strategies` 选一个现成策略 → 问清市场、品种、时间区间和成本 → `get_data_coverage` 看本地数据，不够就经同意后 `submit_data_download`（下载公开行情）→ `backtest_preflight` → 经同意后 `submit_backtest`，按 `banbot-research` 的结果核对规则汇报。当前连接是只读的（没有提交工具）时，说明下一步在 Web UI 里点哪里。工具报缺凭据或数据库时照错误的 `next` 做，不猜。
6. 演示后给用户 5 个可直接说的例子（研究：“帮我回测一下 xx 策略”；实盘：“看看今天有没有异常订单”；多机器人：“所有机器人现在总风险多大”；脚本：“每天早上给我发一份行情摘要”；排障：“为什么机器人没下单”），并说明：我只读、不下单；任何会改动东西的操作，我都会先复述、等你点头，删除、停启部署和实盘操作还要你在网页上批准（见 `banbot-risk-confirm`）。
7. 默认只读、真实账户默认关闭。用户想让我操作交易时，不要直接尝试，先按 `banbot-deploy-check` 讲清楚开启步骤和风险。
8. 之后的分流交给 `banbot-router`；每日检查见 `banbot-daily-check`；出错见 `banbot-troubleshoot`。
