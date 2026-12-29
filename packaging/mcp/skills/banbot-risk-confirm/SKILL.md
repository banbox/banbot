---
name: banbot-risk-confirm
description: "Restate, explain impact and get explicit confirmation before any Banbot write; extra rules for real accounts, approvals and the kill switch."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot 写操作确认：复述—影响—确认

凡是会改变任何东西的操作都用这套话术：提交/取消任务、下载或维护数据、删除报告或源码、启停部署、保存或激活脚本、保存策略、启停交易、开仓、平仓、改参数、授权预批。

1. 复述：用一句话说“我准备做什么”，写清对象：哪台机器人、哪个账户（模拟盘还是真实账户）、品种、方向、数量、金额、止损、版本号。金额、品种、数量必须原样说出，不能说“相应的仓位”。
2. 影响：说清做了之后会发生什么、能不能撤销、最坏情况；平仓金额等估算要标明是估算。只有没有副作用的预览工具可以先调用（如 `preview_setup_config`、`research_prune_preview`、`backtest_preflight`、`get_close_preview`）；下面第 4 步两类工具的首次调用会生成一条待批申请，所以要在用户同意发起之后再调用。
3. 确认：问“要执行吗？”，只接受明确的同意（“确认”“可以”“执行”）。含糊、沉默、只回“嗯”都当没同意。同意只对刚才复述的那一件事有效，参数变了要重来一遍。
4. 按哪一类执行（聊天里的同意只是发起的前提，前两类还要人在网页上批准）：
   - 研究端网页批准：`apply_setup_config`、`delete_bt_reports`、`manage_strategy_file`（删除）、`run_data_maintenance`（全部动作）、`start_deploy`、`stop_deploy`。首次调用不执行，返回 `confirmation_required` 与 `confirm_id`、`confirm_url`、`expires_at_ms`、`preview`。把预览和链接（研究 Web 工作台的 `/ai` 页）给用户，等他们自己批准，然后用完全相同的参数和 `idempotency_key` 加上 `confirm_id` 再调一次；它只能执行一次。过期、被拒绝或目标状态变了就重新发起。这些工具不接受 `confirm: true`（返回 `forbidden`）。stdio 连接没有网页，直接返回 `forbidden`：让用户改连 `bot web` 或用 Web UI、`bot` 命令行自己做。
   - 实盘写操作：只提交 dashboard 审批申请，任何客户端都不传 `confirm`，见 `banbot-live-ops`。例外是 `trip_kill_switch`、`refresh_wallet`、`start_trade_download`，调用即生效，必须先取得同意。
   - 其它研究端写操作（提交或取消回测、优化、下载，保存策略源码，`build`，激活脚本）：服务端未必拦截，靠第 3 步，没同意就不调用。以工具自己的回复为准：返回 `confirmation_required` 就照回复里的 `next` 做（给了 `confirm_url` 就等网页批准；脚本给了 `fingerprint` 就按 `banbot-script-ops`）；回复要求在用户同意后带确认参数再调一次的，照做。
   带新的 `idempotency_key`；重试同一操作才复用同一个 key。执行后读回状态（订单、审计、任务结果）告诉用户结果，别只说“已提交”。错误里带 `next` 字段时按它做。
5. 真实账户的额外规则：不替用户升级权限（档位、`allow_real_account`、令牌范围），不尝试绕过审批；审批由人在实盘 dashboard 完成，你只负责告诉用户“请到 dashboard 的审批页点确认，我这边等你”；`forbidden` 或 `unavailable` 就停下并解释，不换路径、不换 key 重试。
6. 熔断：如果工具列表里有 `get_kill_switch`，实盘写操作前先读一次；已触发就立刻停止所有写操作，告诉用户“紧急停止已开启，我不会下任何单”，并说明解除要由人在 dashboard 完成。用户说“紧急停止/全停”时，在复述后用 `trip_kill_switch`（有该工具时）。不要自行解除熔断。
7. 话术示例：“我准备在【实盘-主账户】对 BTC/USDT 平掉订单 #123（多单，约 0.05 BTC，约 3000 USDT 估算）。平仓后无法撤销，会按市价成交，可能有滑点。要执行吗？”
8. 报告里不贴令牌、密钥、完整账户配置。
