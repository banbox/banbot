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

The assistant selects the first model by configuration key. The developer assistant can use research tools. The live assistant requires `api_server.mcp.enable` and follows the server and user's permission limits for the selected account. The browser stores the conversation text locally.

Orders, balances, positions and related tool results stay in the browser by default. Chat messages are sent to the model. To share the trading results, explicitly set `agent_share_trading_data: true` on the selected model and restart the server. The assistant shows the active setting. Developer assistant download references open the task status, symbols and requested time window.

## Dry-run approvals

Live MCP write tools and the dashboard assistant can request approval on a runtime-backed bot with `env: dry_run`. Production account enablement requires separate acceptance testing. To allow requests, set `api_server.mcp.enable`, `api_server.mcp.approvals.enable` and `api_server.enforce_legacy_write_roles` to `true`. Set `api_server.mcp.approvals.node` to a stable identifier of 1–64 ASCII letters, digits, underscores or hyphens.

Under `api_server.mcp.approvals.rules`, configure exactly one rule for each `account` and `principal` pair. `principal` is the applicant's API login username. Give the applicant read-only dashboard roles such as `guest` on every accessible account. Set both the user's `mcp_level` and the server's `api_server.mcp.level` high enough for the requested actions. Configure a separate dashboard login with the `admin` role for that account to review requests.

| MCP tool | Required level | Rule `actions` value |
| --- | --- | --- |
| `set_trading_switch` | `operate` | `pause_entries` or `resume_entries` |
| `close_order` | `operate` | `close_order` |
| `close_all_orders` | `trade` | `close_all_orders` |
| `force_enter` | `trade` | `force_enter` |
| `set_job_params` | `trade` | `set_job_params` |
| `set_job_enabled` | `trade` | `enable_job` or `disable_job` |

Allow exact symbol and strategy names through `pairs` and `strategies`. For actions involving notional, set positive `max_order` and `max_cumulative` limits by currency. Closes use the symbol's quote currency. Manual entries use `legal`. `max_order` caps each target and `max_cumulative` caps the total preview notional reserved for dispatch over the last hour. `max_calls` (1–600) caps both requests and dispatches, counted separately over the last hour. `max_in_flight` (1–8) caps dispatches awaiting a recorded result. Each applicant may have up to 10 unexpired pending requests per node and account.

1. Request a write using the dashboard assistant, or call the live `POST /api/mcp` with `X-Authorization: Bearer <JWT>` and `X-Account`. Use an `idempotency_key` of up to 128 bytes with no whitespace or control characters. The response includes `approval_id`, an `approval_url` under `/dash/approvals`, a preview and a two-minute expiry. Identical requests with the same key return the existing approval. `confirm: true` is rejected.
2. As a different administrator for the same account, open **Approvals** in the dashboard or follow **Review approval** from the assistant. Review the account, action, parameters, targets and notional, then re-enter your own dashboard password to approve or reject. A changed target set or increased exposure can make a preview stale. The assistant shows the preview in the browser and sends only the approval reference and confirmation flag to the model as the write tool result.
3. Refresh the approval detail or use the applicant's `get_operation` tool with `id` equal to the `approval_id`. If dispatch is `unknown` or `partial`, check the approval detail and the bot's orders before requesting another operation. The dashboard and `get_operation` show Hub command evidence when available. The server keeps approvals and results on disk and never automatically replays a claimed dispatch, including after restart.

To stop new requests and approvals, set `api_server.mcp.approvals.blocked: true` in the bot configuration. For a running bot, create `mcp-approvals.block` in its data directory to block them without restarting. Existing records remain available for review while the approval store is open.

## Strategy project AGENTS.md

```markdown
## Banbot Agent access

- Connect to the banbot MCP server using banbot mcp --datadir <data directory> or Streamable HTTP at http://127.0.0.1:8001/api/mcp.
- Call list_skills and use get_skill to read banbot-research, banbot-optimize, or banbot-live-ops. Cite task IDs in backtest conclusions.
- Poll get_task after submitting a run. Reuse the same idempotency_key and arguments for retries.
- Use read tools for live checks. For dry-run writes, request an approval, direct the reviewer to the dashboard link and use get_operation to check the outcome by ID.
- Keep raw configuration, API keys and account credentials on the server.
```
