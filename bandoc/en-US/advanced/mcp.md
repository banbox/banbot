# MCP research tools

Start from the strategy project directory with the Banbot binary that contains its strategies. MCP uses the developer Web data directory and database configuration.

## Local stdio

For clients that accept JSON MCP configuration, set the executable and data directory paths.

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

Set the client transport to Streamable HTTP and the endpoint to `http://127.0.0.1:8001/api/mcp`. When Web starts with `--password`, configure HTTP Basic Auth on every request using the username `banbot` and the same password.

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

## Read-only live gateway

Run the gateway in a separate process with `banbot mcp gateway --config /run/gateway/gateway.json`. The default Streamable HTTP endpoint is `http://127.0.0.1:8010/api/mcp`. Configure clients to send `Authorization: Bearer <client-token>` on every request. For remote access, put an HTTPS reverse proxy in front of the gateway.

On each robot, enable the private read endpoint with a separate node credential and an explicit grant for its bound account.

```yaml
api_server:
  enable: true
  mcp:
    gateway_read:
      token_file: /run/secrets/robot-read-token
      grants:
        observer: [paper]
```

Use a different random node token for each robot, generated with `openssl rand -hex 32`. Give the gateway a matching token through `token_file` or `token_env` for that node. Use HTTPS for remote robot URLs. The gateway has its own client token registry. A client grant must name the node and account, and the subject must also be granted on the robot. The registry uses SHA-256 digests, an exact audience and an expiry of at most one hour. Replace the registry atomically to rotate or revoke tokens. See `docker/gateway.md` in the repository for sample configuration and provisioning commands.

Call `list_nodes` to discover authorized node and account pairs. Select both explicitly on every read. For orders, pass `data.source.next_cursor` as `before_id` on the next call. Each response reports the node, source and time the gateway fetched it. `cached: true` identifies a cached response. The catalog contains account monitoring tools.

## Research workflow

1. Call `get_kb` and `list_strategies` to find engines and strategies. Use `get_config_schema` for configuration field types.
2. Check data with `get_data_coverage`. Read raw values with `query_series` and pass its `source.next_cursor` as the next page's `after_ms`. Send times as Unix milliseconds. Select custom K-line columns in `fields`.
3. Pass inline YAML in `configs` to `backtest_preflight`. Queue a run with `submit_backtest` and poll its task ID with `get_task`. Use `submit_data_download` for downloads. Reuse the same `idempotency_key` and arguments when retrying a submission.
4. Call `compare_backtests` with two to eight backtest IDs. Queue optimization with `submit_optimize` and read trials and rolling windows with `get_optimize_trials`. Pass the offset fields from `source.next_cursor` to read the next page. Use `cancel_task` for a queued or locally running backtest or optimization.

Keep the client's Banbot process open while stdio tasks run. To enable source editing and builds, start the server with `--mcp-write`. Pass the `digest` from `get_strategy_source` when saving source.

Stdio task responses include a `notice` that running tasks stop when the host process exits.

## Browser assistant

Open **Assistant** in the developer Web or dashboard toolbar. Add a GLM or OpenAI-compatible model under `llm_models` in the server configuration, set its key through the environment, and restart the server.

```yaml
llm_models:
  assistant:
    api_type: openai
    name: your-tool-calling-model
    base_url: https://your-provider.example/v1
    api_key: ${BANBOT_ASSISTANT_API_KEY}
```

The assistant selects the first model by configuration key. The developer assistant can use research tools. The live assistant requires `api_server.mcp` and follows the server and user's permission limits for the selected account. Before confirming a live write, review the account, order count, notional and arguments in the preview. The browser stores the conversation text locally.

Orders, balances, positions and related tool results stay in the browser by default. Chat messages are sent to the model. To share the trading results, explicitly set `agent_share_trading_data: true` on the selected model and restart the server. The assistant shows the active setting. Developer assistant download references open the task status, symbols and requested time window.

## Strategy project AGENTS.md

```markdown
## Banbot Agent access

- Connect to the banbot MCP server using banbot mcp --datadir <data directory> or Streamable HTTP at http://127.0.0.1:8001/api/mcp.
- Call list_skills and use get_skill to read banbot-research, banbot-optimize, or banbot-live-ops. Cite task IDs in backtest conclusions.
- Poll get_task after submitting a run. Reuse the same idempotency_key and arguments for retries.
- Use read tools for live checks. Preview live writes and wait for a human to review and confirm.
- Keep raw configuration, API keys and account credentials on the server.
```
