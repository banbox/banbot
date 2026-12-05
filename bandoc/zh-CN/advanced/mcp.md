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

## 独立实盘只读网关

用 `banbot mcp gateway --config /run/gateway/gateway.json` 启动独立进程。Streamable HTTP 的默认端点为 `http://127.0.0.1:8010/api/mcp`。客户端每次请求携带 `Authorization: Bearer <client-token>`。远程访问通过 HTTPS 反向代理接入。

在每个机器人上启用专用只读入口，为绑定账户配置独立的节点凭据和主体授权。

```yaml
api_server:
  enable: true
  mcp:
    gateway_read:
      token_file: /run/secrets/robot-read-token
      grants:
        observer: [paper]
```

用 `openssl rand -hex 32` 为每个机器人生成不同的随机凭据，再从该节点的 `token_file` 或 `token_env` 向网关注入相同值。远程机器人使用 HTTPS URL。网关另有客户端令牌清单，校验 SHA-256 摘要、audience 和最长一小时的有效期。客户端须获准访问目标节点和账户，且主体须获机器人授权。原子替换清单可轮换或撤销令牌。完整配置和生成命令见仓库的 `docker/gateway.md`。

调用 `list_nodes` 获取可用节点和账户，读取时显式选定两者。订单下一页把 `data.source.next_cursor` 传给 `before_id`。结果包含节点、来源及网关取数时间，`cached: true` 表示命中缓存。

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

多个模型按配置键排序。开发助手可使用研究工具，实盘助手要求启用 `api_server.mcp`，并同时受服务器和当前登录用户的权限级别约束。实盘写操作先显示影响预览，请核对账户、订单数、名义金额与参数，再点击确认。聊天文本保存在当前浏览器中。

助手默认在浏览器内显示订单、余额、持仓等交易数据。聊天消息仍发送给模型。需要让模型读取相关工具结果时，在助手选用的模型下显式设置 `agent_share_trading_data: true` 并重启服务。抽屉显示当前设置。开发助手的下载任务引用可打开品种、时间窗和状态详情。

## 策略项目 AGENTS.md

```markdown
## Banbot Agent 接入

- 连接 MCP 服务 banbot，使用本机命令 banbot mcp --datadir <数据目录> 或 Streamable HTTP 地址 http://127.0.0.1:8001/api/mcp。
- 调用 list_skills 并用 get_skill 读取 banbot-research、banbot-optimize 或 banbot-live-ops。回测结论引用任务 ID。
- 提交后轮询 get_task。重试时复用同一个 idempotency_key 和参数。
- 实盘巡检使用只读工具。写操作先取预览，由人核对并确认。
- 配置文件原文、API key 和账户凭据应留在服务器上。
```
