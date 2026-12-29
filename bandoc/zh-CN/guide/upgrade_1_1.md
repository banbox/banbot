---
title: "从 v1.0.15 升级到 v1.1.0"
---

标【不兼容】的项升级前必须处理。策略项目要 `go get github.com/banbox/banbot@v1.1.0` 后重新编译；本版本要求 banexg v1.0.6。

## 升级步骤 {#steps}

1. 停机器人与 `bot hub`，备份数据目录与数据库。
2. 运行启动检查 `bot tool check-ledger <execution 目录> --json`。它只读，列出会被拒绝启动的账本。
3. Hub 与连接它的机器人一起升级。
4. 检查下列不兼容项。
5. 启动机器人。

没有新增数据库迁移，账本结构版本不变。降级回 v1.0.15 时注意：旧版本在任一次对账成功后会解除本应需要人工处理的风控冻结。

## 不兼容变化 {#breaking}

- 【不兼容】**线性合约合约乘数**：OKX、Gate、KuCoin、HTX、MEXC 上合约乘数不为 1 的线性合约，旧账本里成本、盈亏按该倍数出错，按资金定仓的下单量也不对。现在乘数为 1，含旧记录的账本拒绝启动（`old_contract_units`）。先在场所核对并平掉持仓，再用 `bot tool new-ledger <数据目录> --name <机器人名> --force-with-open-positions` 归档账本。
- 【不兼容】**OKX 衍生品账本**：规则版本改变，已有 OKX 合约登记的账本拒绝启动。升级前平仓，升级后执行 `new-ledger`。
- 【不兼容】**账本金额精度**：同一品种的两条持仓记录精度不一致时拒绝启动（`money_scale_conflict`）。
- 【不兼容】**`capital_weight`**：同账户多个时序策略时，设置了权重的取其份额、其余平分；未写 `engine` 的权重现在同样生效。合计超过 1 或时序策略权重为 0 时拒绝加载。
- 【不兼容】**策略进程的环境变量**：banbot 启动的回测、优化、构建和脚本子进程不再继承全部环境变量，`HOME` 换成临时空目录。策略读取的其他变量须列入 `BanChildEnvPass`（逗号分隔）。
- 【不兼容】**研究端 MCP 的破坏性操作**需要人在 Web 的 `/ai` 页批准，`confirm: true` 不再接受；stdio 下这些工具返回 `forbidden`。见 [MCP](../advanced/mcp.md)。
- 【不兼容】**错误的凭证返回 401**，不再按匿名客户端处理。反向代理自带的 Basic Auth 须在转发前去掉 `Authorization` 头。
- 【不兼容】**配对密钥的脚本写入**需要审批规则；以 `agent:` 开头的用户名和账户名被拒绝。
- 【不兼容】**信号推送 `signal_version` 4**：`multiplier` 对线性加密合约恒为 1，接收端须同步更新。见[通知](./notifications.md#signal_format)。

## 行为变化 {#behaviour}

- 币本位（反向）合约可以实盘（`prod`、`test`），`base_currency` 必须写结算币。首次实盘请用小额核对账本与场所。
- 加密期权数量按标的币数，合约乘数为 1。
- 账户账本与场所不符时照常启动但处于风控冻结。数据源或订单管理器出错引起的冻结须重启或手动解冻；其他原因对账一致后自动解除。
- 同一订单的多次改单会合并；最终无法生效时策略收到 `EvtOrderRejected`（`protection_not_applied`、`order_edit_not_applied`）。
- `dry_run` 各账户有独立订单历史，`strat_perf` 评分按机器人、环境和账户保存。见[实盘指南](./live_trading.md#upgrade-history-scores)。
- `bot init` 生成模拟盘工作区和随机仪表盘密码。
- 拒绝启动时，`--error-format json` 的致命行带稳定的 `reason` 字段。

## 配置与命令 {#config}

没有删除或改名的配置键。新增 `ai_advice`、`report_tag_names`、`order_guard.late_fee_cap`、`run_policy[].no_review_apply`、`api_server.mcp.call_log`、`signal_push.api_url` 以及 `llm_models` 的价格与截止日期字段，见[配置](./configuration.md)。

新增命令：`tool check-ledger`、`tool new-ledger`、`tool release-lease`、`mcp setup`、`mcp status`。

## AI 功能 {#ai}

不配置时回测与实盘不调用模型。

- 连接 AI 客户端：见[把 AI 客户端接到模拟盘机器人](../advanced/ai_connect.md)。
- 技能默认改为英文；系统语言为中文时装中文版，也可用 `--lang cn` 指定。
- AI 建议 `ai_advice.mode`：`off`、`replay`、`shadow`、`paper`；`prod`、`test` 账户只接受 `off`。见 [AI 建议](./ai_advice.md)。
- AI 客户端的实盘写操作须经账户管理员在仪表盘批准。

## 已修复，请核对是否受影响 {#fixed}

- **止损修改可能丢失**（v1.0.2 至 v1.0.15）：同一订单的两次修改在前一次生效前提交时，后一次被丢弃且只记告警。升级后核对在持订单的止损与止盈。
- **`/ai` 页配对码**（v1.0.2 至 v1.0.15）：`bot web` 签发时读不到 MCP 地址，无法完成配对。升级后重新签发。
