---
name: banbot-data-maintenance
description: "Check Banbot data coverage and gaps, download missing data safely and verify the result."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot 数据维护

目标：确认数据完整、需要时补齐，不破坏已有数据。

1. 先查：`list_symbols` 看有哪些品种，`get_data_coverage` 看起止与缺口，`get_series_schema` 看字段，`query_series` 抽样几页核对（时间戳为 Unix 毫秒，说明时区）。
2. 判断：缺口在开头、中间还是结尾；是交易所休市/停牌/新上市造成的（正常），还是下载失败；NULL 与 0 要分清。
3. 补数据：用 `submit_data_download` 提交，先按 `banbot-risk-confirm` 复述品种、周期、起止时间、数据源，得到同意后再提交，带新的 `idempotency_key`。用 `get_task` 轮询。
4. 验证：下载完成后重新 `get_data_coverage`；数据库有“写后才可见”的延迟，没看到新数据先等待再读，不要马上判定失败或重复下载。
5. 改动已存数据用 `run_data_maintenance`（`export`、`import`、`purge`、`correct`），只在用户要求修复时用；`purge` 会删除所选周期的全部数据，`import` 会改数据，先建议备份（导出）。每个动作都要人在研究 Web 工作台批准：首次调用返回计划、`confirm_id` 和 `confirm_url`，批准后用相同参数加 `confirm_id` 再调一次（见 `banbot-risk-confirm`）。stdio 连接下它返回 `forbidden`，让用户在 Web UI 数据页或用 `bot` 命令行做。
6. 汇报：补了什么、缺口前后对比、剩余无法补的原因。
