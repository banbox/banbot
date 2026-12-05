# MCP 研究工具

在策略项目目录中使用包含该项目策略的 Banbot 可执行文件。MCP 与开发 Web 使用同一份数据目录和数据库配置。

## 本机 stdio

在策略项目根目录编译，使用已初始化的研究数据目录及其数据库。

```sh
go build -o bot .
./bot mcp doctor --datadir /path/to/research-data
./bot mcp install --client claude-code --datadir /path/to/research-data
./bot mcp install --client claude-code --datadir /path/to/research-data --apply
```

第一条 `install` 只预览。应用时仅更新受 Banbot 管理的 `banbot` 条目，替换已有文件前会在同目录创建私有备份。相同参数重复安装时跳过写入。用 `./bot mcp install --client claude-code --uninstall --apply` 删除受管理条目。手工创建的同名服务器会保留。应用后重启或重新加载客户端。

| `--client` | 安装位置 |
| --- | --- |
| `claude-code` | 策略项目根目录的 `.mcp.json`。共享前检查其中的本机路径，并在 Claude Code 中批准项目服务器。 |
| `claude-desktop` | macOS 为 `~/Library/Application Support/Claude/claude_desktop_config.json`，Windows 为 `%APPDATA%\Claude\claude_desktop_config.json` |
| `codex` | `$CODEX_HOME/config.toml`，未设置时为 `~/.codex/config.toml` |
| `cursor` | `~/.cursor/mcp.json` |

`./bot mcp config --client codex --datadir /path/to/research-data` 只打印 TOML 片段，其它客户端使用 JSON。用 `--project-dir` 指定其它策略项目，用 `--binary` 选择已编译的策略二进制，用可重复的 `--config` 指定研究 YAML 文件路径。生成的配置只带路径和权限选择。凭据留在服务端的研究配置或环境变量中。Windows 使用编译后的 `.exe` 和 PowerShell 调用语法。

`doctor` 启动指定的二进制，检查项目和数据目录、MCP 握手、工具权限和策略注册。可加 `--strategy ma:demo` 核对特定策略。启动参数应与安装时一致。

生成的 stdio 配置默认带 `--read-only`。需要提交研究任务、下载或取消时，给 `install` 或 `config` 加 `--allow-research-run`，诊断该权限时也给 `doctor` 加同一参数。使用单独的研究数据目录和数据库。生成的配置不开放源码编辑、构建和实盘交易。

仓库提供 [Claude Code 插件和独立 skills](../../../packaging/mcp/README.md)。插件会提示填写策略二进制、项目和数据目录。独立 skills 可装入支持 `SKILL.md` 的客户端。

需要项目指南和只读示例时，可在项目根目录执行以下命令，也可以在「新建策略」时勾选「添加 Agent 指南和只读 MCP 示例」。

```sh
./bot mcp scaffold --project-dir .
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

本机 stdio 和直连回环 HTTP 默认具有 `run` 权限，可使用全部 `read` 工具，并提交、重跑或取消任务。`--mcp-write` 开启 `edit`。经转发的 HTTP 请求须通过 Basic Auth，仅获得 `read` 权限。反向代理须保留 `Forwarded` 或 `X-Forwarded-For` 等转发头。

保存 `submit_backtest`、`rerun_backtest` 或 `submit_optimize` 返回的任务 ID。重新连接后可用同一 ID 调用 `get_task`。响应包含阶段 `stage`、进度 `progress`、更新时间 `updated_at_ms`、终态标记 `terminal`、可用的产物 URI 和重试建议。支持进度通知的客户端可设置 `_meta.progressToken` 并传入最多 5000 毫秒的 `wait_ms`。断线后按 ID 轮询可恢复最新已保存状态。stdio 任务依赖宿主进程，异常中断的下载可能保留最后保存的状态。

用 `submit_backtest_batch` 或 `submit_backtest_grid` 每批提交最多 64 个回测，再用 `get_backtest_batch` 查任务 ID。支持资源的客户端可发现版本化知识与配置 schema，通过 `banbot://reports/v1/backtests/{task_id}/config` 和 `/summary` 读取已授权的脱敏快照。原有知识和 schema 工具仍可用。开发端提供 `backtest_review`、`optimization_review` 提示。实盘端提供 `readonly_inspection` 提示及账户隔离的订单、成交、因子、停机和审计工具。

用 `banbot://reports/v1/optimizations/{task_id}/trials` 读取优化试验首屏，后续页使用 `get_optimize_trials`。

工具响应含 `request_id`。调用失败时读取 `error.code`、`error.retryable` 和 `error.retry_after_ms`。`in_progress` 表示仍在执行，`rate_limited` 表示限流，`not_found` 表示未找到，`forbidden` 表示权限不足。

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
