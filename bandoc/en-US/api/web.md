# web and its subpackages

web assembles HTTP services; it does not implement a second engine/account model. Development replay and live monitoring use distinct typed dependencies/lifecycles.

## Development server

web.NewDevCommandWithFactory(factory) injects the entry-owned server factory. web/dev RuntimeFactory takes context, exchangeName and market, returning data.RuntimeDeps, cleanup and error. Temporary data-tool tasks keep private state and release external dependencies according to borrowing contracts.

Development APIs use the same entry backtest preflight/execution factory. They do not rebuild unified configuration, field origins or TS/CS/mixed routing. Loading configuration is read-only; explicit editor saves use conflict checks and atomic writes. Reading old YAML never migrates production data.

Open **Task center** in the development navigation to find downloads, archive imports, builds, backtests, and optimizations for the workspace. Filter by task type or status and open a task to see its inputs, progress, failure details, logs, and available artifacts. Copy the task link to reopen it in the same workspace. The cancel button appears when the server can cancel that task. Downloads and imports show their current phase and available count of written rows. Rows written before cancellation may remain.

Start a backtest draft from a data range or from an optimization trial with its parameters and training window. A time-series backtest report can open an optimization draft with its saved configuration and research window. Review the draft before submitting it.

## Live monitoring

web.StartApiWithRuntimeDeps(lifecycle, deps biz.RuntimeDeps) and web/live.StartApiWithRuntimeDeps bind the current task. HTTP/auth/WebSocket/order/wallet operations use instance state. The lifecycle owner stops admission then joins handlers/writers.

Slow-client WebSocket monitoring is bounded and does not block trading callbacks. Shutdown rejects new handlers and waits for admitted work. web.StartApi() is a compatibility facade; new multi-task paths use explicit dependencies.

OrderArgs, ForceExitArgs, CloseArgs, JobItem and LoginRequest belong to web/live, not the live strategy package. Routes and validation follow the actual server registration.

See [entry](entry.md), [runtime](runtime.md) and [live trading](../guide/live_trading.md).

## Access and authentication

- Development WebUI: `bot web --host 127.0.0.1 --port 8000`. Binding to `0.0.0.0` or `::` requires `--password`; Basic Auth uses username `banbot`. The UI can edit strategy files and build code.
- Live Dashboard: enabled by `api_server`, with users and account roles configured there. `enable: true` requires a non-empty `api_server.jwt_secret_key` (the JWT signing key; keep it secret), otherwise startup is refused. Its authentication is separate from development Basic Auth.
- Live `/api/kline`, `/api/kline/csv/upload` and `/api/ws` routes sit outside the JWT group. Restrict listening or authenticate through a reverse proxy for remote access; Dashboard login does not protect every route.

See [Quick start](../guide/quick_local.md) and [Live trading](../guide/live_trading.md) for setup. Development backtest tasks launch child processes; task arguments currently split on spaces, so avoid spaces in associated input/output paths.
