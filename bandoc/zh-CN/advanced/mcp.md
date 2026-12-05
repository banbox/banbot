# MCP 研究工具

在策略项目目录中使用包含该项目策略的 Banbot 可执行文件。MCP 与开发 Web 使用同一份数据目录和数据库配置。

## 本机 stdio

支持 JSON MCP 配置的客户端可使用以下配置。路径替换成实际的可执行文件和数据目录。

```json
{
  "mcpServers": {
    "banbot": {
      "command": "/path/to/banbot",
      "args": ["mcp", "--datadir", "/path/to/data"]
    }
  }
}
```

## Streamable HTTP

```sh
banbot web --mcp --mcp-port 8001 --datadir /path/to/data
```

客户端类型选 Streamable HTTP，地址填 `http://127.0.0.1:8001/api/mcp`。如果 Web 启动参数带有 `--password`，客户端需为每个请求配置 HTTP Basic Auth，用户名为 `banbot`，密码与开发 Web 相同。

```json
{
  "mcpServers": {
    "banbot": {
      "type": "http",
      "url": "http://127.0.0.1:8001/api/mcp"
    }
  }
}
```

## 研究流程

1. 用 `get_kb` 和 `list_strategies` 了解引擎和可用策略。用 `get_config_schema` 查询配置字段类型。
2. 用 `get_data_coverage` 检查数据。用 `query_series` 读取原始时序值，并将响应中的 `source.next_cursor` 作为下一页的 `after_ms`。查询时间使用 Unix 毫秒。K 线自定义列填在 `fields` 中。
3. 将 YAML 以内联 `configs` 传给 `backtest_preflight`。用 `submit_backtest` 提交，随后按任务 ID 调 `get_task`。下载用 `submit_data_download`。重试同一次提交时保留同一个 `idempotency_key` 和原参数。
4. 用 `compare_backtests` 比较 2 至 8 个回测。用 `submit_optimize` 提交优化并通过 `get_optimize_trials` 查看试验和滚动窗口。读取下一页时，将 `source.next_cursor` 的偏移字段传回工具。用 `cancel_task` 取消排队或本实例运行的回测和优化。

使用 stdio 提交任务时，在任务结束前保持客户端的 Banbot 进程开启。需要编辑策略源码或触发构建时，在服务器启动参数中加入 `--mcp-write`。保存源码时传 `get_strategy_source` 返回的 `digest`。

stdio 的任务工具响应附带 `notice`，提示宿主退出后运行中的任务会停止。

## 浏览器助手

在开发 Web 或实盘仪表盘右上角打开「助手」。在服务器配置的 `llm_models` 中添加一个 GLM 或 OpenAI 兼容模型，将密钥通过环境变量配置，然后重启服务器。

```yaml
llm_models:
  assistant:
    api_type: openai
    name: your-tool-calling-model
    base_url: https://your-provider.example/v1
    api_key: ${BANBOT_ASSISTANT_API_KEY}
```

助手按配置键排序并选用首个模型。开发助手可使用研究工具。实盘助手要求启用 `api_server.mcp.enable`，并受服务器及当前账户登录用户的权限级别约束。聊天文本保存在当前浏览器中。

助手默认在浏览器内显示订单、余额、持仓等交易数据。聊天消息仍发送给模型。需要让模型读取相关工具结果时，在助手选用的模型下显式设置 `agent_share_trading_data: true` 并重启服务。抽屉显示当前设置。开发助手的下载任务引用可打开品种、时间窗和状态详情。

## 模拟交易审批

实盘 MCP 写工具和仪表盘助手可在使用运行时依赖且 `env: dry_run` 的机器人上发起审批。真实交易账户启用前须另行验收。开放申请时，将 `api_server.mcp.enable`、`api_server.mcp.approvals.enable` 和 `api_server.enforce_legacy_write_roles` 都设为 `true`，并为 `api_server.mcp.approvals.node` 设置稳定标识，长度为 1–64，只能使用 ASCII 字母、数字、下划线或连字符。

在 `api_server.mcp.approvals.rules` 中，每个 `account` 和 `principal` 组合须配置且仅配置一条规则。`principal` 是申请人的 API 登录用户名。申请人的所有可访问账户均应使用 `guest` 等只读仪表盘角色。将用户的 `mcp_level` 和服务器的 `api_server.mcp.level` 都设为所需动作的级别或更高。另配置一个具有同账户 `admin` 角色的仪表盘登录用户处理审批。

| MCP 工具 | 所需级别 | 规则的 `actions` 值 |
| --- | --- | --- |
| `set_trading_switch` | `operate` | `pause_entries` 或 `resume_entries` |
| `close_order` | `operate` | `close_order` |
| `close_all_orders` | `trade` | `close_all_orders` |
| `force_enter` | `trade` | `force_enter` |
| `set_job_params` | `trade` | `set_job_params` |
| `set_job_enabled` | `trade` | `enable_job` 或 `disable_job` |

在 `pairs` 和 `strategies` 中填写允许的确切品种和策略名。涉及名义金额的操作需按币种设置正数 `max_order` 和 `max_cumulative`。平仓使用品种的报价币，手动入场使用 `legal`。`max_order` 限制单个目标，`max_cumulative` 限制过去一小时内占用派发额度的预览名义金额之和。`max_calls`（1–600）分别限制过去一小时内的申请数与派发数。`max_in_flight`（1–8）限制尚未记录结果的派发数。每个节点和账户下，每位申请人最多同时持有 10 条未过期的待审批请求。

1. 在仪表盘助手中申请写操作，或携带 `X-Authorization: Bearer <JWT>` 和 `X-Account` 调用实盘 `POST /api/mcp`。传入最长 128 字节且不含空白或控制字符的 `idempotency_key`。响应包含 `approval_id`、指向 `/dash/approvals` 的 `approval_url`、影响预览及两分钟有效期。同键且相同的请求返回原审批。`confirm: true` 会被拒绝。
2. 由同账户的另一位管理员从仪表盘打开「审批」，或通过助手的「查看审批」进入详情。核对账户、动作、参数、目标和名义金额，然后重新输入自己的仪表盘密码以批准或拒绝。目标集合变化或风险敞口增加可使预览失效。助手在浏览器内显示预览，作为写工具结果发给模型的只有审批引用和待确认标记。
3. 刷新审批详情，或由申请人使用 `get_operation` 查询，将 `approval_id` 作为 `id` 传入。派发状态为 `unknown` 或 `partial` 时，先核对审批详情和机器人订单，再发起其他操作。仪表盘和 `get_operation` 会显示可用的 Hub 命令证据。服务端将审批及结果持久化到磁盘，已占用派发额度的操作在重启后也不会自动重放。

在机器人配置中设定 `api_server.mcp.approvals.blocked: true` 可阻止新申请和批准。机器人运行期间，可在数据目录创建 `mcp-approvals.block` 即时阻断，无须重启。审批库保持打开时仍可查看已有记录。

## 策略项目 AGENTS.md

```markdown
## Banbot Agent 接入

- 连接 MCP 服务 banbot，使用本机命令 banbot mcp --datadir <数据目录> 或 Streamable HTTP 地址 http://127.0.0.1:8001/api/mcp。
- 调用 list_skills 并用 get_skill 读取 banbot-research、banbot-optimize 或 banbot-live-ops。回测结论引用任务 ID。
- 提交后轮询 get_task。重试时复用同一个 idempotency_key 和参数。
- 实盘巡检使用只读工具。模拟交易写操作先发起审批，引导审批人打开仪表盘链接，再通过 get_operation 按 ID 查询结果。
- 配置文件原文、API key 和账户凭据应留在服务器上。
```
