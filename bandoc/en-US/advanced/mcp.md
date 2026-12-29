---
title: "MCP research tools"
---

Start from the strategy project directory with the Banbot binary that contains its strategies. MCP uses the developer Web data directory and database configuration.

To let an AI client ask a paper robot for trades, follow [Connect an AI client in five minutes](./ai_connect.md).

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

Use `./bot mcp config --client codex --datadir /path/to/research-data` to print a TOML snippet. The other clients use JSON. `--project-dir` selects a different project, `--binary` selects its compiled binary, and repeatable `--config` supplies research YAML file paths. The generated entry carries paths and the permission selection. Keep credentials in the server-side research configuration or environment. On Windows, use the compiled `.exe` and invoke it with PowerShell syntax. These stdio commands accept only the four clients above (`install` also `auto`); VS Code, Gemini CLI, Windsurf and generic clients use the HTTP entries of [One-click connection](#one-click-connection-pairing-code).

`doctor` launches the specified executable, checks the project and data directories, negotiates MCP, and verifies tool permissions and strategy registration. Add `--strategy ma:demo` to require a particular registration. Use the same launch options as for installation.

The generated stdio entries default to `--read-only`. `--read-only` exposes exactly the research tools declared at level `read` (including the read-only backtest artifact queries); there is no separate allow list. To allow research submissions, downloads and task cancellation, add `--allow-research-run` to `install` or `config`, and use it with `doctor` to check that profile. Scope the data directory and database to research. Source editing, building and live trading are outside the generated configurations.

### One-step install

Claude Code plugin (workflow skills plus the read-only research MCP server; needs Claude Code 2.1.292 or later):

```sh
claude plugin install banbot --marketplace banbox/banbot
```

All three plugin paths are optional. The binary defaults to `banbot` on `PATH` (a release install or your own strategy build is usually named `bot`: set its absolute path under `/plugin configure banbot@banbot`), and the project and data directories are detected as described below. The workspace must have finished first-run setup (a usable config in the data directory and a reachable database), or the server fails to start.

Without the plugin, one command in the strategy project writes the MCP entry and installs the skills (use `--client codex` for Codex, which gets the skills in the user directory; Claude Code gets them in the project's `.claude/skills`):

```sh
./bot mcp install --client claude-code --datadir /path/to/research-data --skills --apply
```

Detection of unset paths (`mcp install`, `config`, `doctor`, and `bot mcp` given an empty `--project-dir`): the project is `BanStratDir`, else the working directory, else the executable's folder; the last two count only with `main.go` and a `go.mod` that requires `github.com/banbox/banbot`. The data directory is `BanDataDir`. When nothing matches the command fails and says what to set; it guesses no other folder. Claude Code's `.mcp.json` is only written into the working directory or the `--project-dir` you name.

See [packaging/mcp](https://github.com/banbox/banbot/blob/main/packaging/mcp/README.md) for packaging details. The standalone skills work in any client that supports `SKILL.md`.

Skills are available in English (default) and Chinese under the same names. The plugin ships the English text. `get_skill` and `get_strategy_research_guide` take `lang: "cn"` for Chinese. `bot mcp skills install`, `banbot research install` and `banbot research init` take `--lang en|cn`; `mcp install` and `mcp connect` accept it with `--skills`. Without it, a Chinese `LC_ALL`/`LC_MESSAGES`/`LANG` or macOS UI language selects Chinese. Six skills (live operations, strategy migration, optimization, research and the two script skills) exist in English only.

For optional project guidance and a read-only example, run the scaffold command from the strategy project or select **Add agent guide and read-only MCP example** in **New Strategy**.

```sh
./bot mcp scaffold --project-dir . --apply
```

## Streamable HTTP

```sh
banbot web --datadir /path/to/data
```

`banbot web` serves the developer MCP at `127.0.0.1:8001/api/mcp` by default, with no extra flag. Use `--mcp-port` to change the port and `--mcp=false` to disable it. If only the default port is busy, Web warns and still starts; a port conflict with an explicit `--mcp` or `--mcp-port` fails startup.

Set the client transport to Streamable HTTP and the endpoint to `http://127.0.0.1:8001/api/mcp`. When Web starts with `--password`, configure HTTP Basic Auth on every request using the username `banbot` and the same password.

A request that sends a credential must pass the check. A wrong or revoked key, a wrong password, or an `Authorization` header with an unset variable such as `Bearer ${BANBOT_MCP_TOKEN}` gets `401`; it is never treated as an anonymous local client. Without `--password`, remove the header (or set the variable) to connect. The same applies to the Web UI port: without a password it refuses every request that carries `Authorization`, so a reverse proxy that adds its own Basic Auth in front of it must strip the header (nginx: `proxy_set_header Authorization "";`).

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

## One-click connection (pairing code)

A non-technical user opens the **Connect AI** page of the research Web UI or the live dashboard, picks an access level and a client, and pastes the generated one-sentence prompt into Claude Code, Codex, Cursor, Claude Desktop, VS Code, Gemini CLI, Windsurf or any other MCP-capable Agent. The Agent then runs the commands below to write its configuration. The prompt contains only a pairing code that is valid for 15 minutes and works once, never a long-lived token.

- Fixed entry names keep several servers apart in one Agent: `banbot-research`, `banbot-live-<name>` for one live robot, `banbot-fleet` for the gateway.
- A pairing code must be created by a signed-in person: the research Web UI (`banbot web`, MCP is on by default), or on the live side a dashboard user with the `admin` role on the account who re-enters the password. The level cannot exceed the creator's (live: the lower of `api_server.mcp.level` and the user's `mcp_level`, both `read` when unset; a refusal names the one in the way). Research tokens top out at `operate`; what a research client without a token can do is described under [Research workflow](#research-workflow). A token is only a channel: live `trade` is still subject to approvals and real-account restrictions.
- A key from a connect code reads with the access of the administrator who created it, but its requests are its own: the applicant is `agent:<key id>`, a principal with no account roles. It can only ask. An approval rule must name `agent:*` (every paired key) or `agent:<key id>` (see [Dry-run approvals](#dry-run-approvals)); any administrator of the account, the key's creator included, then approves each request by entering their dashboard password. The key itself can approve nothing and cannot change rules, keys or passwords. Keys issued earlier behave the same way; pairing again is not needed. Revoking a key, its expiry, or its creator losing the `admin` role also stops its pending requests from being approved and turns off the key's write tools. Script proposals need a rule too; what a key can do directly is listed under [What an AI client key can do](#key-limits).
- Default lifetimes: `read` 7 days, `operate` 24 hours, `trade` 8 hours; `operate`/`trade` are capped at 24 hours. Only SHA-256 digests are stored in `mcp/tokens.json` under the data directory (0600). The UI lists tokens redacted and revokes them immediately. Live tokens also honor the user's `allow_ips`.

Commands the Agent runs:

```sh
bot mcp connect <code> --client auto --from <server URL>            # preview, does not consume the code
bot mcp connect <code> --client auto --from <server URL> --apply    # redeem, write the config, then self-check
bot mcp doctor --name banbot-research [--client codex]               # handshake, server name, tools and level, token expiry; with --client it also confirms that AI client's config lists the connection
bot mcp skills install --client claude-code                          # install skills (codex too; other clients need --dir)
```

`--from` is the address that serves MCP: the MCP port of `bot web` (default `http://127.0.0.1:8001`, not the Web UI port 8000) or the dashboard address of a live bot. Pointed at another address, `connect` says what it found there and which to use; the code stays unused.

`--client` is `claude-code`, `codex`, `cursor`, `claude-desktop`, `vscode`, `gemini`, `windsurf`, `generic` (prints a snippet; with `--apply` it needs `--token-env VAR`, otherwise it refuses and leaves the code unused) or `auto` (detect installed clients). By default the token is written in plain text to the client's user-level config (mode 0600) and to `~/.banbot/mcp/<name>.token`; With `--token-env VAR` the client config holds only an environment-variable reference (`connect` still saves the token file). Project-level configs may be committed, so a project-level write of a plain token is refused without `--force`. This includes VS Code, whose default location is the project's `.vscode/mcp.json`: pass `--token-env VAR` (the file then holds only `${env:VAR}`; set the variable in the environment VS Code starts from), or `--force` and keep that file out of git. With `--client auto`, only VS Code is skipped and the other clients are configured. `--skills` installs for `claude-code` and `codex` only. Plain http to a non-local host needs `--allow-insecure-http`; prefer https.

Without a code you can install by hand: `bot mcp install --client vscode --role live --name main --url https://host --token-env BANBOT_TOKEN [--account main] --apply` (`--yes` equals `--apply`, `--uninstall --apply` removes it). `bot mcp config --url ...` only prints a snippet. Local research tokens: `bot mcp token create|list|revoke --datadir ...`; raising to `operate` needs an interactive terminal. The installer treats an HTTP entry named `banbot-*` whose URL ends in `/api/mcp` as its own and may replace or remove it; any other entry with the same name is kept and the command refuses. In Codex only the blocks it marked are edited.

If `bot` is missing: `curl -fsSL https://raw.githubusercontent.com/banbox/banbot/main/scripts/install/install.sh | sh` (Windows: `install.ps1`; both support `--dry-run` / `-DryRun` and verify `checksums.txt`). Releases must attach `banbot_<tag>_<os>_<arch>.tar.gz` (`.zip` on Windows) and `checksums.txt`; the `Release Binaries` workflow (`.github/workflows/release-binaries.yml`) builds and uploads them when a `v*` tag is pushed, and can be run manually to backfill a release. Without them the installer fails with 404.

## What AI clients did (call log)

With `api_server.mcp.enable`, the bot records the tool calls that reach its live `/api/mcp` endpoint, including reads and refused calls. A dashboard user with the `admin` role on the account sees it under **Operations audit → AI client calls** (`GET /api/bot/mcp_calls`). It is not an MCP tool, and an API key works only on `/api/mcp`, so a paired client cannot read it.

- **Recorded:** time, account, tool name, the level it needs (`read`, `operate` or `trade`) and whether it reads or writes, API key id and label (never the key; for a login token, the name the client sent), outcome (`ok` or an error code), duration and a short error text.
- **Not recorded:** arguments and results. Error text is kept only for refusals, with argument values, quoted text, paths and numbers masked; other errors keep just the failing field name. Requests rejected before reaching a tool (bad credentials, account or IP not allowed) are not listed, and neither are the dashboard assistant and the fleet gateway.
- **Storage:** `live-mcp-calls.sqlite` in the data directory, by default 30 days and 20,000 records per account (pruned periodically, so the count can briefly exceed the cap). Recording does not block a call; if it cannot keep up, records are dropped and the page shows how many.

Recording is on by default (keys `call_log.*` below). Turning it off keeps the existing file; delete it to erase the history.

## Live MCP configuration keys

All keys are under `api_server.mcp` in the robot configuration.

| Key | Default | Effect |
| --- | --- | --- |
| `enable` | `false` | Serve the live `/api/mcp` endpoint and give the dashboard assistant its tools |
| `level` | `read` | Ceiling `read` / `operate` / `trade`; unknown values mean `read`. The effective level is the lower of this and the user's `mcp_level` (default `read`) |
| `allow_real_account` | `false` | Let approvals act on a non-`dry_run` account, see [Dry-run approvals](#dry-run-approvals) |
| `approvals.enable` | `false` | Accept approval requests |
| `approvals.blocked` | `false` | Refuse new requests and approvals |
| `approvals.node` | none | Stable node identifier, required with approvals |
| `approvals.rules` | empty | One rule per account and principal |
| `approvals.rules[].daily_max_calls`, `daily_max_notional` | unset | Caps on dispatches and notional per UTC day; required on a real account |
| `approvals.rules[].valid_from`, `valid_until` | unset | RFC3339 window of the rule; `valid_until` is required on a real account |
| `approvals.rules[].reduce_only` | `false` | Allow only `pause_entries`, `close_order`, `close_all_orders`, `disable_job` |
| `approvals.rules[].allow_symbols` | empty | Further pair allowlist on top of `pairs` |
| `approvals.rules[].allow_params` | empty | Allowed `set_job_params` names with `min`/`max`; empty adds no restriction |
| `approvals.slippage_buffer` | `0` | Price buffer on estimated notionals, `0`–`0.1`; `0` means none on `dry_run` and `0.005` on a real account |
| `approvals.max_consecutive_failures` | `0` | Trip the kill switch after this many failed or unknown dispatches in a row; `0` means 3 on a real account and off on `dry_run` |
| `call_log.disable` | `false` | Stop recording AI client calls |
| `call_log.retention_days` | `30` | Days a call record is kept, 1–365 |
| `call_log.max_rows` | `20000` | Records kept per account, 1–200000 |
| `gateway_read.token_env` / `token_file` | none | Node credential of the read-only gateway endpoint; one of the two is required |
| `gateway_read.grants` | none | Gateway subject → accounts it may read |
| `gateway_link.enable` | `false` | Dial out to a gateway |
| `gateway_link.url`, `node_id` | none | Gateway origin (`wss://`; `ws://` only for loopback) and the node ID bound to the node token |
| `gateway_link.label` | empty | Display name in `list_nodes` |
| `gateway_link.token_env` / `token_file` | none | Node token; one of the two is required |
| `gateway_link.dashboard_url` | empty | Public dashboard origin used in approval links and notifications; read even when the link is off |
| `gateway_link.grants` | empty | Optional subject → accounts allowlist; empty accepts any subject the gateway authorizes |
| `gateway_link.write_actions` | empty | Write tools accepted as approval requests from the gateway; empty rejects them |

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

Use a different random node token for each robot, generated with `openssl rand -hex 32`. Give the gateway a matching token through `token_file` or `token_env` for that node. Use HTTPS for remote robot URLs. The gateway has its own client token registry. A client grant must name the node and account, and the subject must also be granted on the robot. The registry uses SHA-256 digests, an exact audience and an expiry bounded by the gateway's `max_token_hours` (default 24, at most 720); tokens stay revocable. Replace the registry atomically to rotate or revoke tokens. See `docker/gateway.md` in the repository for sample configuration and provisioning commands.

Call `list_nodes` to discover authorized node and account pairs. Select both explicitly on every read. The node checks that any bound execution ledger belongs to the selected account. For orders, pass the top-level `source.next_cursor` back as `cursor` on the next call. A `null` cursor ends pagination. Gateway performance queries cover up to 31 days. Each response reports the node, source and time the gateway fetched it. `cached: true` identifies a cached response. Tool errors use the standard MCP error fields. Overload returns `rate_limited`, and node timeouts or unavailability return `unavailable`, with retry guidance.

### Robots that dial out, and one entry for many robots

A robot behind NAT can connect to the gateway instead of being polled. On the gateway host, issue one node token per robot. The secret is shown once:

```bash
banbot mcp gateway node-token issue --file node-tokens.json --node-id paper-eu --account paper --label "Paper EU" --days 90
```

Add `"node_token_file": "/run/gateway/node-tokens.json"` to the gateway configuration and this to the robot:

```yaml
api_server:
  mcp:
    gateway_link:
      enable: true
      url: wss://gateway.example.net
      node_id: paper-eu
      token_file: /run/secrets/paper-eu.nodetoken
      dashboard_url: https://paper-eu.example.net
```

One link announces every account the robot serves, so the node token and `grants` must cover all of them. The robot reconnects with exponential backoff. The gateway marks a node offline after 45 seconds without a heartbeat, and revoking its token (`node-token revoke`) disconnects it within seconds. `list_nodes` reports each robot's `label`, `online` and `last_seen`. An Agent needs only the `banbot-fleet` entry: `get_fleet_overview`, `get_fleet_risk` and `list_fleet_orders` summarize every online robot and return `partial: true` with per-node errors when some fail.

#### Writes only file requests

Add `write_actions` to a client token and list the same actions in the robot's `gateway_link.write_actions` to let an Agent file approval requests such as `set_trading_switch` or `close_order` through the gateway. The gateway never approves, rejects or executes. The request enters the robot's local approval flow as the local user `gateway:<subject>`, and an administrator must still approve it in that robot's dashboard; the returned `approval_url` points there. `trip_kill_switch` may be triggered through the gateway as self-protection, but only the robot can reset it.

#### Pairing codes

With `pairing_file`, `public_url` and `admin_token_file` configured, an operator runs `banbot mcp gateway pair --config gateway.json --level read --client claude-code` to get a one-time code and a paste-ready prompt. The Agent exchanges the code for a token, so a non-technical user installs once and keeps using it.

## Server instructions, error hints and annotations

On connect, the research server, a live robot and the gateway each send server instructions (MCP `instructions`): which read-only tools to call first, how writes are approved, and that figures must come from tool results. When only some tools are exposed (for example `--read-only`), the instructions say so; resources and prompts stay available.

When a tool fails, `error.next` suggests what to do next (missing permission, rate limit, state conflict, operation in progress, not found). Tools that delete data, close positions, stop or pause something, cancel tasks or start and stop deployments carry the `destructiveHint` annotation, so a client can ask you before calling them. Annotations are hints only; the server still enforces permission levels and approvals.
Research task tools (backtests, optimization, comparisons, data tasks) return the reason of a rejected argument or configuration (for example `run_policy is required`), with server folders removed. An internal failure returns only an error ID; search the server log for it.

## AI advice tools

A live robot offers `get_advice_status`, `list_advice` (pass `id` for one decision with its input and raw answer) and `score_advice`, all `read` level and limited to the account of the request. Text written by a model in their results is untrusted data. No MCP tool can push a posture. Fields and rules: [Dashboard API](../guide/dashboard_api.md#ai-advice).

## Approving destructive research tools

`apply_setup_config`, `delete_bt_reports`, `manage_strategy_file` (delete), `run_data_maintenance` (all actions), `start_deploy` and `stop_deploy` do not run on an MCP client's word:

1. Call the tool without `confirm`. The reply carries `confirmation_required`, `confirm_id`, `confirm_url` (the `/ai#confirm=<id>` page at the address `bot web` listens on; with `0.0.0.0` it names `127.0.0.1`, so replace the host when you open it from another machine), `expires_at_ms` and a `preview` built from the current target. Nothing changes.
2. The user opens the link and approves or rejects. The card names the client that asked (its access key label, or the name the client reports about itself), and the navigation entry shows how many requests are waiting. The decision route takes no API token and no MCP tool reaches it. It cannot tell the Web page from another program that can send requests to `bot web` (with `--password`, one that knows the password).
3. Repeat the identical call, including `idempotency_key`, adding `confirm_id`.

A confirmation expires after 5 minutes, works once, and is bound to the tool, its arguments and the state of the target: a changed target returns `conflict`. `confirm: true` is rejected. Under stdio (`bot mcp`) these tools return `forbidden` because no Web UI serves the approval; use `bot web`, or the Web UI and CLI directly. The process holds at most 50 confirmations, in memory.

The `apply_setup_config` preview lists each setting that changes, with secrets masked.

Script activation on a research server is different: the client confirms by echoing a fingerprint (`confirm_fingerprint`); no human is involved on a research node.

## Research workflow

1. Call `get_kb` and `list_strategies` to find engines and strategies. Use `get_config_schema` for configuration field types.
2. Check data with `get_data_coverage`. Read raw values with `query_series` and pass its `source.next_cursor` as the next page's `after_ms`. Send times as Unix milliseconds. Select custom K-line columns in `fields`.
3. Pass inline YAML in `configs` to `backtest_preflight`. `configs` is laid over the workspace configuration (`config.yml`, `config.local.yml`, the server's `--config` files), so write only what differs; the client never needs a credential. `database.url` and `database.sid_registry_url` come from the workspace and are not returned. A `database.url` you set yourself replaces it, and then neither of the workspace's connection strings is used. An omitted, empty or masked (`••••••••`) `database.url` means the workspace one; a mask anywhere else is rejected and the error names the key. The other workspace credentials are left out of the run: account keys, mail, notification channels, `signal_push`, `api_server`, `llm_models`, market and venue options, and other keys or values that look like credentials. `markets`, `accounts`, `wallet_amounts`, `pair_params`, `pairs`/`pairlists` and `stake_amount`/`stake_pct` replace the workspace values as a whole when you set them; other mappings merge key by key. `backtest_preflight`, `submit_backtest`, the batch and grid tools and `submit_optimize` with inline `configs` all do this, so a configuration that passes preflight can be submitted. `rerun_backtest` takes only the database settings from the workspace. Files apply in `paths` order, later over earlier (default: `config.yml`, other names, `config.local.yml`). Queue a run with `submit_backtest` and poll its task ID with `get_task`. Use `submit_data_download` for downloads. Reuse the same `idempotency_key` and arguments when retrying a submission. A passed preflight only says the configuration is valid: `data_check` states how far data coverage was checked (it is reported, not enforced); with gaps the run downloads missing public candles itself unless `bt_no_kline_download` is set, and `next` says what to do.
4. Call `compare_backtests` with two to eight backtest IDs. Queue optimization with `submit_optimize` and read trials and rolling windows with `get_optimize_trials`. Pass `source.next_cursor` back as `cursor` to read the next page. Use `cancel_task` (`task_id`) for a queued or locally running backtest, optimization, download or import. List tools (`list_backtests`, `list_tasks`, `search_backtest_logs`) take the opaque `source.next_cursor` back as `cursor`.

Keep the client's Banbot process open while stdio tasks run. `banbot web` lets loopback clients edit strategy source and trigger builds by default (`--mcp-write` defaults to on; pass `--mcp-write=false` for read/run only). The stdio command `bot mcp` keeps this off unless you pass `--mcp-write`. Pass the `digest` from `get_strategy_source` when saving source. For a strategy written for an older Banbot, preview the automatic migration to the current API with the read-only `migrate_strategy_source` (it returns the migrated `source`, the original file `digest` and the `applied`/`skipped`/`review` lists, and writes nothing), then save with that `digest`; the `banbot-migrate-strategy` skill describes the workflow.

Local stdio and direct loopback HTTP clients that send no API token get `run` access. This includes all `read` tools and lets clients submit, rerun, or cancel tasks. `--mcp-write` adds `edit` access: on by default for `web`, off by default for the `bot mcp` stdio command. A research API token caps a connection at `run` (`operate` token) or `read` (`read` token), so under `bot web` a paired client has less access than a loopback client without a token. Forwarded HTTP requests require Basic Auth or an API token and receive `read` access. A reverse proxy must preserve a forwarding header such as `Forwarded` or `X-Forwarded-For`.

**An API key is not a sandbox unless a password is set.** Without `--password`, a program on the same computer can leave the key out and connect directly over loopback, which gives it `edit` access under `bot web`. To set a password, restart with `bot web --password <password>` and pair again or configure HTTP Basic Auth; a request then needs the password or a key, and a key limits it to the key's level.

Save the ID returned by `submit_backtest`, `rerun_backtest`, or `submit_optimize`. The same ID works with `get_task` after reconnecting. The response includes `stage`, `progress`, `updated_at_ms`, `terminal`, available artifact URIs and a retry suggestion; a failed task also has `failure`, the first line of its error without secrets or server directories. Clients can pass `_meta.progressToken` with `wait_ms` up to 5000 to receive progress notifications during that call. Polling recovers the latest saved state. Stdio tasks depend on the host process. An interrupted download can retain its last saved status. A finished task's `run_progress` holds only `elapsed_ms`. A running task's `run_progress` has `elapsed_ms`, `progress_basis` (what `progress` measures: weighted pipeline stages, not a bar count; no time remaining is estimated) and, while a time-series backtest replays, `replay_pct` and an estimated `simulated_date`.

Read results with `get_backtest_report_snapshot` (a few KB: headline metrics, distortion warnings, run card) or `get_backtest_summary` (about 10 KB: all scalar metrics, warnings, run card). The summary lists what it left out under `omitted_bytes`; add `include`: `equity` (equity and return series, can exceed 300 KB), `groups` (breakdown tables, about 30 KB), `symbols` or `all` (can exceed 500 KB). Orders are paged by `get_backtest_orders`.

A backtest that processed no candle still ends as completed, but task views (`get_task`, `list_backtests`) and both report tools carry `no_data: true` with `no_data_reason` (including the `next` step); do not quote it as a "0% return". `run_facts` gives the bars processed, the order count and the period in days. `compare_backtests` leaves such a task's metrics empty with a `NO_DATA` warning, metric sorting puts it last, and no deployment preview can be built from it.

Use `submit_backtest_batch` or `submit_backtest_grid` for up to 64 runs and `get_backtest_batch` for their task IDs. Clients with resource support can discover versioned knowledge and schemas and read authorized snapshots at `banbot://reports/v1/backtests/{task_id}/config` and `/summary`. The knowledge and schema tools remain available. The server provides `backtest_review` and `optimization_review` prompts. The live MCP server provides `readonly_inspection` and account-scoped tools for orders, fills, factors, shutdown and audit history.

Use `list_tasks` to find research, build, download and import tasks. Read status by ID with `get_task_center_status` or `banbot://tasks/v1/{task_id}/status`. On a password-protected dev Web server bound to loopback with managed deployments enabled, direct authenticated MCP HTTP clients can also use `list_deployments` and `get_deployment` to check paper deployments.

On live MCP, `get_inspect_result` and `banbot://live/v1/inspector/latest` show the last saved inspector findings for the selected account. Use `list_operations` (returns `{items, next_cursor}`; pass `cursor` for the next page) to find your recent approval IDs and `get_operation` to read a specific approval.

For optimization trials, read `banbot://reports/v1/optimizations/{task_id}/trials` and use `get_optimize_trials` for subsequent pages.

Tool responses include `request_id`. On error, inspect `error.code`, `error.retryable` and `error.retry_after_ms`. `in_progress` indicates an operation is still running, `rate_limited` indicates throttling, `not_found` indicates a missing resource, and `forbidden` indicates insufficient permission.

## Research a strategy from external source

Prepare local read-only historical data, a Banbot JSON market snapshot for the same venue and market, and a Go toolchain. Use the CLI or `research_init` to create a private schema 3 Go workspace. Add `--banbot-source /abs/banbot` to initialize against a local checkout.

```sh
banbot research init ./external.pine ./research-run --config ./research.yml --markets ./markets.json --protocol default
./research-run/workspace/build.sh
cd ./research-run/workspace
```

Codex can load the skill from `.agents/skills/strategy-research`. Add this entry to the workspace's `.codex/config.toml`, replacing `/abs/research-run` with the absolute run path.

```toml
[mcp_servers.banbot]
command = "/abs/research-run/workspace/banbot"
cwd = "/abs/research-run/workspace"
args = ["mcp", "--datadir", "/abs/research-run/workspace/data", "--project-dir", "/abs/research-run/workspace", "--mcp-write"]
```

For Claude Code, run `banbot research install .claude/skills` from the workspace and merge this entry into the project's `.mcp.json`.

```json
{
  "mcpServers": {
    "banbot": {
      "command": "/abs/research-run/workspace/banbot",
      "args": ["mcp", "--datadir", "/abs/research-run/workspace/data", "--project-dir", "/abs/research-run/workspace", "--mcp-write"]
    }
  }
}
```

> Use Banbot's strategy-research skill to implement and fully research ../source.md and deliver a checked UPI report.

Install the skill in your usual project with `banbot research install .agents/skills`, or read it and its references with `get_strategy_research_guide`. MCP can access the run at the strategy project's parent. To create a run with `research_init`, start MCP with an allowed destination such as `--research-root /abs/research-runs`. Connect to the new workspace and its private data directory for backtests. Reconnect to the rebuilt workspace executable after each build.

The default workflow covers conversion, build, probe, timeframe screening, parameter search, frozen holdout and reporting. `smoke` reduces the trial budget. `light` runs conversion, build, probe and reporting. Change the protocol with a recorded reason using `research_set_protocol` or CLI `research set-protocol`. Reports and metrics include deviations that affect the grade and confidence. `timeframes_changed` records a change to the candidate list. `screen_minimum_reduced` records a screening minimum below the default.

Send `{"withdraw":{"id":"screen-15m","reason":"Removed this candidate"}}` as a standalone plan in `research_plan` or through `banbot research plan RUN_DIR PLAN.json` to withdraw a row with no task or trial artifacts such as a preflight record. The withdrawal history records the reason, and the trial slot becomes available again. `research_advance` and `research_revalidate` submit or poll one trial per call. Online `research_audit` reads fill price ranges synchronously. Each bar query has a five-second timeout, and the audit follows the client deadline and cancellation. Repeat the same call after a timeout to recompute.

Run `banbot research check RUN_DIR` with an official binary you trust. It verifies the portable evidence in the run and lists skipped external checks. Automated order audit uses the time-series backtest ledger. Each run records its registered metrics in `metrics-registration.json`. Combine them with `banbot research summary --registered RUN_DIR [RUN_DIR...]`. The skill includes three optional Python tools for fill analysis (`verify_fills.py`), TimescaleDB coverage (`coverage.py`), and a randomized entry baseline (`random_entry_baseline.py`).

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

The assistant uses the first chat-capable model by configuration key; with several entries you can choose one in the drawer. The developer assistant can use research tools. The live assistant requires `api_server.mcp.enable` and follows the server and user's permission limits for the selected account. Entries with `api_type: anthropic` cannot serve the assistant and are listed as unavailable.

Conversations are saved on the server in `<datadir>/agent/sessions.sqlite`, visible only to the account and login that created them, kept for 30 days after their last use and deletable in the drawer. A run keeps going when you close the page (at most 16 model rounds and 5 minutes), but from that moment it can only read: a step that changes something is not run, the conversation records it, and you ask for it again. A change already under way completes. Reopen the drawer to read the run, or press Stop to end it. Two switches per conversation are off by default:

- **Continue when a submitted task finishes** (research server): when a backtest or optimization the assistant submitted ends, it looks at the result and writes its conclusion into the conversation. A task is waited for at most 7 days.
- **Read-only check once a day** (at most 5 conversations): one review every 24 hours while the server runs.

Both use read tools only and cannot submit, change or trade anything. Unless the model has `agent_share_trading_data: true`, it cannot read the results, so the conclusion only says that the task ended.

Under each answer a line lists the tools queried for it, or says that no data was queried. A dashed underline marks a number that was not found in those tool results. It is a hint only: it does not mean the number is wrong, and a number without it is not proven right.

Orders, balances, positions and related tool results stay in the browser by default, and so does strategy source read by the assistant. Chat messages are sent to the model. To share them, explicitly set `agent_share_trading_data: true` (trading results) or `agent_share_strategy_source: true` (strategy source) on the selected model and restart the server; each is independent. Saved conversations contain only what the model received, so a withheld result is not available after a reload. The assistant shows the active settings. Developer assistant download references open the task status, symbols and requested time window.

## Paper trading with an AI client {#paper-ai}

A complete configuration for a dry run that an AI client can watch and, with your approval, pause or close positions on. It uses public market data and needs no exchange key or model key.

```yaml title="paper_ai.yml"
name: my-bot                       # different for every bot
env: dry_run                       # paper account: no real orders
markets:
  crypto: {venue: binance, type: linear}
base_currency: USDT
pairs: ['BTC/USDT:USDT', 'ETH/USDT:USDT']
wallet_amounts: {USDT: 10000}
stake_amount: 100
leverage: 2
run_policy:
  - {name: 'examples:ma_cross', engine: time_series, run_timeframes: [1m]}
accounts:
  user1: {}
database:
  db_type: timescale
  url: ${BOT_DATABASE_URL}
  auto_create: true
api_server:
  enable: true
  bind_ip: 127.0.0.1
  port: 8001
  jwt_secret_key: ${BOT_JWT_SECRET}
  users:
    - {user: user1, pwd: '${BOT_PASSWORD}', acc_roles: {user1: admin}, mcp_level: operate}
  mcp:
    enable: true
    level: operate
    gateway_link:
      dashboard_url: http://127.0.0.1:8001   # makes approval links absolute
    approvals:
      enable: true
      node: my-bot
      rules:
        - principal: "agent:*"     # every paired key
          account: user1
          actions: [pause_entries, close_order]
          pairs: ['BTC/USDT:USDT', 'ETH/USDT:USDT']
          strategies: ['examples:ma_cross']
          max_order: {USDT: 200}
          max_cumulative: {USDT: 400}
          max_calls: 10
          max_in_flight: 1
          daily_max_calls: 20
```

```sh
export BOT_DATABASE_URL='postgresql://user:password@127.0.0.1:5432/banbot?sslmode=disable'
export BOT_JWT_SECRET="$(openssl rand -base64 48)" BOT_PASSWORD='<12-or-more-characters>'
./bot trade --datadir "$PWD/data" --no-default --config paper_ai.yml
```

Then sign in at `http://127.0.0.1:8001` as `user1` (the UI needs `bot tool install-ui` once, with the same `--datadir`), open **Connect AI**, pick `operate`, and give the generated prompt to your AI client. Its close and pause requests appear under **Approvals**, where you decide them with your password.

## Dry-run approvals

Live MCP write tools and the dashboard assistant can request approval on a runtime-backed bot with `env: dry_run`. A real account also needs `api_server.mcp.allow_real_account: true`, a runtime with exactly one tradable account, and on every rule `max_order`, `max_cumulative`, `daily_max_notional`, `daily_max_calls`, `max_calls`, `max_in_flight`, `pairs`, `strategies` and a `valid_until` at most 30 days ahead; otherwise approvals stay off and the start-up log says why. To allow requests, set `api_server.mcp.enable` and `api_server.mcp.approvals.enable` to `true`. Set `api_server.mcp.approvals.node` to a stable identifier of 1–64 ASCII letters, digits, underscores or hyphens.

Under `api_server.mcp.approvals.rules`, configure exactly one rule for each `account` and `principal` pair. `principal` names the applicant, in one of two forms:

- An AI client connected with a pairing code: `agent:*` for every paired key, or `agent:<key id>` for one key (the ID appears on the approval page and in the Connect AI list of keys). A key's own rule wins over `agent:*`. The limits of `agent:*` (calls, pending requests, daily and hourly amounts) are shared by all paired keys, so pairing another key adds none, and an unresolved outcome on a real account pauses every key.
- A person or script using a JWT: that API login username. Give it read-only dashboard roles such as `guest` on every accessible account, and set its `mcp_level` high enough. A login with the `admin`, `operate` or `trade` role cannot file requests.

```yaml
api_server:
  mcp:
    enable: true
    level: trade
    approvals:
      enable: true
      node: my-bot
      rules:
        - principal: "agent:*"
          account: acc
          actions: [pause_entries, close_order]
          pairs: ['BTC/USDT:USDT']
          strategies: [my_strategy]
          max_order: {USDT: 100}
          max_cumulative: {USDT: 300}
          max_calls: 10
          max_in_flight: 1
```

A refused request says why: the configuration key that stops it and the offending value of that request (key id, pair, strategy, or a limit with what is already used), naming only the rule that applies to the requester. Pairs match the bot's symbols exactly: a linear contract is `BTC/USDT:USDT`, not `BTC/USDT`.

The server's `api_server.mcp.level`, and for a key also its level and its creator's `mcp_level`, must allow the requested actions. Review requests with a dashboard login that has the `admin` role for the account. `refresh_wallet` and `start_trade_download` run without approval and need the `operate` or `admin` account role for a JWT login; for paired keys see the next section.

| MCP tool | Required level | Rule `actions` value |
| --- | --- | --- |
| `set_trading_switch` | `operate` | `pause_entries` or `resume_entries` |
| `close_order` | `operate` | `close_order` |
| `close_all_orders` | `trade` | `close_all_orders` |
| `force_enter` | `trade` | `force_enter` |
| `set_job_params` | `trade` | `set_job_params` |
| `set_job_enabled` | `trade` | `enable_job` or `disable_job` |

Allow exact symbol and strategy names through `pairs` and `strategies`. For actions involving notional, set positive `max_order` and `max_cumulative` limits by currency. Closes use the symbol's quote currency. Manual entries use `legal`. `max_order` caps each target and `max_cumulative` caps the total preview notional reserved for dispatch over the last hour. `max_calls` (1–600) caps both requests and dispatches, counted separately over the last hour. `max_in_flight` (1–8) caps dispatches awaiting a recorded result. Each applicant may have up to 10 unexpired pending requests per node and account.

1. Request a write using a paired AI client or the dashboard assistant, or call the live `POST /api/mcp` with `X-Authorization: Bearer <JWT>` and `X-Account`. Use an `idempotency_key` of up to 128 bytes with no whitespace or control characters. The response includes `approval_id`, `approval_url`, a preview and a two-minute expiry. The link is absolute when `api_server.mcp.gateway_link.dashboard_url` names the address people open the dashboard at (it is read even with the link disabled); otherwise it is the path, with `approval_url_note` saying so. New requests and their outcomes are sent as `approval_notify` messages on dry-run and real accounts alike (dry-run text starts with `[dry run]`); a notification channel delivers them only if its `msg_types` is empty or lists `approval_notify`. Identical requests with the same key return the existing approval. `confirm: true` is rejected.
2. Open **Approvals** in the dashboard, or follow **Review approval** from the assistant, as an administrator of the same account who is not the applicant. For a key's request the page names the key and who created it, and the creator may decide it. Review the account, action, parameters, targets and notional, then re-enter your own dashboard password to approve or reject. A changed target set or increased exposure can make a preview stale. The assistant shows the preview in the browser and sends only the approval reference and confirmation flag to the model as the write tool result.
3. Refresh the approval detail or use the applicant's `get_operation` tool with the approval ID. The bot checks interrupted dispatches at startup and periodically. After two minutes, an interrupted dispatch with insufficient evidence releases its concurrency slot and shows **Needs review**. The original approval remains on disk and reconciliation sends no orders.
4. For **Needs review**, compare the approval detail with the bot's orders. An administrator for the same account who is not the applicant can select **Manually mark as verified** and re-enter their dashboard password. The approval records who verified it and when. Order fills remain visible in the orders view.

To stop new requests and approvals, set `api_server.mcp.approvals.blocked: true` in the bot configuration. For a running bot, create `mcp-approvals.block` in its data directory to block them without restarting. Existing records remain available for review while the approval store is open.
### What an AI client key can do {#key-limits}

**Script proposals and changes need a rule.** The rule's `actions` must name `script_preauth` (`propose_script_preauth`, a permission proposal) or `script_change` (`activate_script`, `rollback_script` or `disable_script` when they need confirmation), and the key needs the `trade` level; nothing is allowed by default. Key level, creator role and rule are checked again at approval and execution. A gateway subject (`gateway:<subject>`) needs a rule naming it to propose a permission.

- Activation names a version or hash, and that code is what gets approved.
- A `signal` script needs a non-empty `symbols` list, all within the rule's `pairs` (and `allow_symbols`) and covering everything in the script's `meta.subs`.
- Other scripts (strategies and so on) are not limited by symbols, because the run configuration decides what they act on; the rule's `strategies` must list `js:<script name>`.
- Disabling a script needs only the rule.
- A process serving several accounts has one script registry for all of them, so script changes by a key are refused there and a person must make them.
- A permission proposal names a `carrier` listed in `strategies`, symbols within the rule, `max_cost` up to the currency's `max_order`, and cannot outlive the rule's `valid_until`. All permissions of a key (of all keys together under an `agent:*` rule), active and pending, add up: daily notional up to the rule's `daily_max_notional`, daily order count up to `daily_max_calls` (a rule without it allows no proposal).

A key holds at most 4 pending proposals, all paired keys together 12, one applicant 10, the queue 20; proposals per hour are bounded by the rule's `max_calls` (half of it for one key under `agent:*`); repeating a proposal returns the existing one. Proposals are kept in memory only: a restart drops them and they cannot be approved. Audit rows name the applicant `agent:<key id>`.

**What a key does without per-action approval** (every other write only files a request):

- `put_script` (store a script) and `script_run` (dry run); `activate_script`, `rollback_script` and `disable_script` when no confirmation is needed (read-only or notify-only scripts; also refused when the process serves several accounts). A version that was stored but never activated does not go live through a rollback.
- `revoke_script_preauth`: revoke a pre-authorization rule this key proposed, not one written by a person or proposed by another key.
- `trip_kill_switch`: emergency stop (`operate`), immediate and without approval; calling it while already tripped does nothing.
- `refresh_wallet` (`operate`, 6 per minute per key), `start_trade_download` (`operate`, 10 per hour per key) and `get_trade_download` (`operate`; the result includes the download link). A `read` key can call none of the three. A key fetches only the download links it started itself; after a restart, start the download again.

Once the creator loses the account's `admin` role, their keys can only read.

> **Warning: the emergency stop and a lapsed pre-authorization also block script exits.** After the kill switch trips, or a script's pre-authorization rule is revoked or expires, the script's exit requests are refused too, so a position it opened can be left unmanaged. An `operate` key can trip the kill switch and revoke a rule. Close such a position yourself from the dashboard or on the exchange.

**Revoking a key does not undo what was already approved.** Approved pre-authorization rules and activated scripts stay in place; revoke the rules on the "AI safety" page and disable the scripts on the Scripts page.

User and account names may not start with `agent:`, and a rule principal that looks like a mistyped `agent:` (capitals, surrounding spaces, a full-width colon) is a configuration error. `agent:*` covers every key paired now or later; on a real account the start-up log warns about it.

#### Behaviour that changes on upgrade {#key-upgrade}

- A rule naming the key's creator (a user with no account roles) used to let their paired key file requests. It is now refused; write the rule for `agent:*` or `agent:<key id>`.
- A key's `get_operation` and `list_operations` see only the key's own requests, not the creator's.
- A key needs the rules above to file script proposals or script changes.
- A `read` key can no longer call `get_trade_download`, and a key cannot fetch a download someone else started.
- A key can revoke only the pre-authorization rules it proposed.
- A key activates a script by version or hash; rollbacks, automatic ones included, return only to versions that were activated before.
- MCP requests, reads included, are checked against the account roles and key scope for `X-Account`.

## Agent settings

Open **Agent settings** from the developer navigation, dashboard sidebar or assistant panel. The page shows the selected account, visible tools, permission levels, configured models with the reason any of them is unavailable, and both data sharing switches. **Test connection** sends a fixed message to the configured model and reports a failure category.

When a chat fails, the assistant says which kind of failure it was: credentials refused, model or endpoint not found, provider unreachable, rate limit, timeout or an unusable answer. The server log has one `assistant request failed` line with the model entry and HTTP status, never the key. A model whose `api_key` is missing, including an unset environment variable, is shown as unavailable and the assistant is not ready. Only an endpoint on this machine or a private network (such as a local Ollama) may go without a key. External MCP clients manage their own use of tool results.

Select the client (Claude Code, Claude Desktop for stdio, Codex, Cursor, VS Code, Gemini CLI, Windsurf or a generic one) and copy the configuration into the indicated file. Merge the entry into any existing client configuration. Developer Web offers stdio and Streamable HTTP (on by default; disable with `--mcp=false`). For protected developer HTTP, supply `BANBOT_MCP_AUTHORIZATION` in the client environment as `Basic ` followed by the Base64 encoding of `banbot:<Web password>`. For live MCP, enable `api_server.mcp` on the bot and restart. Supply `BANBOT_MCP_AUTHORIZATION` as `Bearer ` followed by a valid JWT and set `BANBOT_MCP_ACCOUNT` to the selected account.

## Strategy project AGENTS.md

```markdown
## Banbot Agent access

- Connect to the banbot MCP server using banbot mcp --datadir <data directory> or Streamable HTTP at http://127.0.0.1:8001/api/mcp.
- Call list_skills and use get_skill to read banbot-research, banbot-optimize, or banbot-live-ops. Cite task IDs in backtest conclusions.
- Poll get_task after submitting a run. Reuse the same idempotency_key and arguments for retries.
- Use read tools for live checks. For dry-run writes, request an approval, direct the reviewer to the dashboard link and use get_operation to check the outcome by ID.
- Keep raw configuration, API keys and account credentials on the server.
```
