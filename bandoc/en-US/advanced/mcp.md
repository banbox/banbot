# MCP research tools

Start from the strategy project directory with the Banbot binary that contains its strategies. MCP uses the developer Web data directory and database configuration.

## Local stdio

From your strategy project, build its binary and point it at an initialized research data directory and its database. Run these commands from the project root.

```sh
go build -o bot .
./bot mcp doctor --datadir /path/to/research-data
./bot mcp install --client claude-code --datadir /path/to/research-data
./bot mcp install --client claude-code --datadir /path/to/research-data --apply
```

Install and uninstall preview by default, including with `--dry-run=false`. Only `--apply` enables writes. Applying updates only the managed `banbot` entry and makes a private backup beside any existing file before replacement. The installer rejects symlinks at the config root, client subdirectories and target file, and requires a regular target file if one exists. Repeating an unchanged install is a no-op. Use `./bot mcp install --client claude-code --uninstall --apply` to remove the entry. A manually created server with the same name is left in place. Restart or reload the client after applying changes.

| `--client` | Install location |
| --- | --- |
| `claude-code` | `.mcp.json` in the strategy project. Review the local paths before sharing this file and approve the project server in Claude Code. |
| `claude-desktop` | `~/Library/Application Support/Claude/claude_desktop_config.json` on macOS or `%APPDATA%\Claude\claude_desktop_config.json` on Windows |
| `codex` | `$CODEX_HOME/config.toml`, or `~/.codex/config.toml` when unset |
| `cursor` | `~/.cursor/mcp.json` |

Use `./bot mcp config --client codex --datadir /path/to/research-data` to print a TOML snippet. The other clients use JSON. `--project-dir` selects a different project, `--binary` selects its compiled binary, and repeatable `--config` supplies research YAML file paths. The generated entry carries paths and the permission selection. Keep credentials in the server-side research configuration or environment. On Windows, use the compiled `.exe` and invoke it with PowerShell syntax.

`doctor` launches the specified executable, checks the project and data directories, negotiates MCP, and verifies tool permissions and strategy registration. Add `--strategy ma:demo` to require a particular registration. Use the same launch options as for installation.

The generated stdio entries default to `--read-only`. To allow research submissions, downloads and task cancellation, add `--allow-research-run` to `install` or `config`, and use it with `doctor` to check that profile. Scope the data directory and database to research. Source editing, building and live trading are outside the generated configurations.

The repository includes a [Claude Code plugin and standalone skills](../../../packaging/mcp/README.md). The plugin prompts for the strategy binary, project and data paths. Standalone skills can be installed separately in a client that supports `SKILL.md`.

For optional project guidance and a read-only example, run the scaffold command from the strategy project or select **Add agent guide and read-only MCP example** in **New Strategy**.

```sh
./bot mcp scaffold --project-dir . --apply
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

Run the gateway in a separate process with `banbot mcp gateway --config /run/gateway/gateway.json`. The default Streamable HTTP endpoint is `http://127.0.0.1:8010/api/mcp`. The listener requires a numeric loopback address unless the gateway config sets `"behind_trusted_proxy": true`. Use that setting only where the deployment restricts access to a trusted reverse proxy. Configure clients to send `Authorization: Bearer <client-token>` on every request. For remote access, put an HTTPS reverse proxy in front of the gateway.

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

Call `list_nodes` to discover authorized node and account pairs. Select both explicitly on every read. The node checks that any bound execution ledger belongs to the selected account. For orders, pass the top-level `source.next_cursor` as `before_id` on the next call. A `null` cursor ends pagination. Gateway performance queries cover up to 31 days. Each response reports the node, source and time the gateway fetched it. `cached: true` identifies a cached response. Tool errors use the standard MCP error fields. Overload returns `rate_limited`, and node timeouts or unavailability return `unavailable`, with retry guidance.

## Research workflow

1. Call `get_kb` and `list_strategies` to find engines and strategies. Use `get_config_schema` for configuration field types.
2. Check data with `get_data_coverage`. Read raw values with `query_series` and pass its `source.next_cursor` as the next page's `after_ms`. Send times as Unix milliseconds. Select custom K-line columns in `fields`.
3. Pass inline YAML in `configs` to `backtest_preflight`. Queue a run with `submit_backtest` and poll its task ID with `get_task`. Use `submit_data_download` for downloads. Reuse the same `idempotency_key` and arguments when retrying a submission.
4. Call `compare_backtests` with two to eight backtest IDs. Queue optimization with `submit_optimize` and read trials and rolling windows with `get_optimize_trials`. Pass the offset fields from `source.next_cursor` to read the next page. Use `cancel_task` for a queued or locally running backtest or optimization.

Keep the client's Banbot process open while stdio tasks run. To enable source editing and builds, start the server with `--mcp-write`. Pass the `digest` from `get_strategy_source` when saving source.

Local stdio and direct loopback HTTP clients get `run` access. This includes all `read` tools and lets clients submit, rerun, or cancel tasks. `--mcp-write` grants `edit` access. Forwarded HTTP requests require Basic Auth and receive `read` access. A reverse proxy must preserve a forwarding header such as `Forwarded` or `X-Forwarded-For`.

Save the ID returned by `submit_backtest`, `rerun_backtest`, or `submit_optimize`. The same ID works with `get_task` after reconnecting. The response includes `stage`, `progress`, `updated_at_ms`, `terminal`, available artifact URIs and a retry suggestion. Clients can pass `_meta.progressToken` with `wait_ms` up to 5000 to receive progress notifications during that call. Polling recovers the latest saved state. Stdio tasks depend on the host process. An interrupted download can retain its last saved status.

Use `submit_backtest_batch` or `submit_backtest_grid` for up to 64 runs and `get_backtest_batch` for their task IDs. Clients with resource support can discover versioned knowledge and schemas and read authorized snapshots at `banbot://reports/v1/backtests/{task_id}/config` and `/summary`. The knowledge and schema tools remain available. The server provides `backtest_review` and `optimization_review` prompts. The live MCP server provides `readonly_inspection` and account-scoped tools for orders, fills, factors, shutdown and audit history.

Use `list_tasks` to find research, build, download and import tasks. Read status by ID with `get_task_center_status` or `banbot://tasks/v1/{task_id}/status`. On a password-protected dev Web server bound to loopback with managed deployments enabled, direct authenticated MCP HTTP clients can also use `list_deployments` and `get_deployment` to check paper deployments.

On live MCP, `get_inspect_result` and `banbot://live/v1/inspector/latest` show the last saved inspector findings for the selected account. Use `list_operations` to find your recent approval IDs and `get_operation` to read a specific approval.

For optimization trials, read `banbot://reports/v1/optimizations/{task_id}/trials` and use `get_optimize_trials` for subsequent pages.

Tool responses include `request_id`. On error, inspect `error.code`, `error.retryable` and `error.retry_after_ms`. `in_progress` indicates an operation is still running, `rate_limited` indicates throttling, `not_found` indicates a missing resource, and `forbidden` indicates insufficient permission.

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
3. Refresh the approval detail or use the applicant's `get_operation` tool with the approval ID. The bot checks interrupted dispatches at startup and periodically. After two minutes, an interrupted dispatch with insufficient evidence releases its concurrency slot and shows **Needs review**. The original approval remains on disk and reconciliation sends no orders.
4. For **Needs review**, compare the approval detail with the bot's orders. A different administrator for the same account can select **Manually mark as verified** and re-enter their dashboard password. The approval records who verified it and when. Order fills remain visible in the orders view.

To stop new requests and approvals, set `api_server.mcp.approvals.blocked: true` in the bot configuration. For a running bot, create `mcp-approvals.block` in its data directory to block them without restarting. Existing records remain available for review while the approval store is open.
## Agent settings

Open **Agent settings** from the developer navigation, dashboard sidebar or assistant panel. The page shows the selected account, visible tools, permission levels, model configuration and trading data sharing status. **Test connection** sends a fixed message to the configured model and reports a failure category. External MCP clients manage their own use of tool results.

Select Claude Code, Codex or Cursor and copy the configuration into the indicated file. Merge the entry into any existing client configuration. Developer Web offers stdio and, when started with `--mcp`, Streamable HTTP. For protected developer HTTP, supply `BANBOT_MCP_AUTHORIZATION` in the client environment as `Basic ` followed by the Base64 encoding of `banbot:<Web password>`. For live MCP, enable `api_server.mcp` on the bot and restart. Supply `BANBOT_MCP_AUTHORIZATION` as `Bearer ` followed by a valid JWT and set `BANBOT_MCP_ACCOUNT` to the selected account.

## Strategy project AGENTS.md

```markdown
## Banbot Agent access

- Connect to the banbot MCP server using banbot mcp --datadir <data directory> or Streamable HTTP at http://127.0.0.1:8001/api/mcp.
- Call list_skills and use get_skill to read banbot-research, banbot-optimize, or banbot-live-ops. Cite task IDs in backtest conclusions.
- Poll get_task after submitting a run. Reuse the same idempotency_key and arguments for retries.
- Use read tools for live checks. For dry-run writes, request an approval, direct the reviewer to the dashboard link and use get_operation to check the outcome by ID.
- Keep raw configuration, API keys and account credentials on the server.
```
