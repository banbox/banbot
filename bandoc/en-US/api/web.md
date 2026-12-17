---
title: "web and its subpackages"
---

web assembles HTTP services; it does not implement a second engine/account model. Development replay and live monitoring use distinct typed dependencies/lifecycles.

This page documents host/engine API. It is outside the [stable import set](../guide/strat_custom.md#sdk_imports) for strategies and its signatures may change between versions; strategy code depends only on the stable set.

## Development server

`web.NewDevCommandWithFactory(factory DevServerFactory)` injects the entry-owned server factory; `web.NewCommand(factories...)` and `web.RunDev(args, factories...)` are the matching command and execution entries. `DevServerFactory` is `web/dev.ServerFactory`: `func(*dev.CmdArgs) (*dev.DevServer, func(), error)`; entry creates the Runtime and session and returns cleanup. `dev.NewDevServer(dev.DevDeps)` takes `Data *data.RuntimeDeps`, the configuration paths, the data maintenance runner and the backtest preflight functions. Temporary data-tool tasks keep private state and release external dependencies according to borrowing contracts.

Development APIs use the same entry backtest preflight/execution factory. They do not rebuild unified configuration, field origins or TS/CS/mixed routing. Loading configuration is read-only; explicit editor saves use conflict checks and atomic writes. Reading old YAML never migrates production data.

Open **Task center** in the development navigation to find downloads, archive imports, builds, backtests, and optimizations for the workspace. Filter by task type or status and open a task to see its inputs, progress, failure details, logs, and available artifacts. Copy the task link to reopen it in the same workspace. The cancel button appears when the server can cancel that task. Downloads and imports show their current phase and available count of written rows. Rows written before cancellation may remain.

Start a backtest draft from a data range or from an optimization trial with its parameters and training window. A time-series backtest report can open an optimization draft with its saved configuration and research window. Review the draft before submitting it.

## Live monitoring

`web.StartApi(lifecycle live.ServerLifecycle, deps *biz.RuntimeDeps) (*ApiServer, *errs.Error)` and the function of the same name in web/live bind the current task. HTTP/auth/WebSocket/order/wallet operations use instance state. The lifecycle owner stops admission then joins handlers/writers.

Slow-client WebSocket monitoring is bounded and does not block trading callbacks. Shutdown rejects new handlers and waits for admitted work. `live.RegisterBotAPI(router, deps)` mounts one task's account routes on a router without authentication; the caller owns access control.

The request/response structures of the live API are defined inside the web/live handlers and are not exported Go types. web/live exports `StartApi`, `RegisterBotAPI`, `RegisterGatewayReadAPI`, `RegisterGatewayLink` and `CreateAuthToken`; routes and validation follow the actual server registration.

See [entry](entry.md), [runtime](runtime.md) and [live trading](../guide/live_trading.md).

## Instrument and market identity

HTTP, WebSocket and MCP payloads identify an instrument with one set of fields (`web/base.SymbolView`):

| Field | Meaning |
| --- | --- |
| `sid` | Instrument id |
| `symbol` | Canonical symbol |
| `scope` | Listing scope of the instrument |
| `asset`, `kind` | Asset class and instrument kind (`spot`, `perp`, `future`, `option`, ...) |
| `market` | Label of the task's market the instrument belongs to (a key under `markets` in the configuration); empty when it is outside every market |
| `venue` | Id of the data venue the instrument is reached through |
| `combined`, `list_ms`, `delist_ms`, `agg_rules` | Combined instrument flag, listing/delisting time (ms), aggregation rules |

A request selects an instrument with `base.InstrumentRef{sid, market, symbol}`, resolved by `base.ResolveInstrument(catalog, ref)`: `sid > 0` reads by sid and ignores the other fields; otherwise `symbol` is looked up inside the market named by `market` (a market label) when given, else in the task's markets in label order. No `sid` and no `symbol`, an unknown market label or an unknown symbol returns an error.

K-line route group `/api/kline` (the same on the development server and the live server): `GET /symbols` (optional `market` label; results sorted by market label and symbol), `GET /hist` and `GET /order_excursion` (`sid`, or `symbol` with an optional `market`), `GET /series`, `GET /data_sources`, `GET /all_inds`, `POST /calc_ind`. The subscribe/unsubscribe messages of `/api/ws` also use `sid`, or `symbol` with an optional `market`. The live login response and statistics describe the task's markets with a `markets` array of `core.MarketRef`: `label`, `profile`, `data_venue`, `trade_venue`, `type`. A request that works on one market answers 400 on a task with several markets when it names none.

## OpenAPI and error format

- `GET /api/dev/openapi.json` describes the published dev routes (symbol and data reads, strategy catalog, series coverage, command palette, script reads, connection tokens and so on). When the dev server uses `--password`, send Basic Auth with username `banbot`. Passwordless access requires a loopback listener and a loopback request host such as `localhost` or `127.0.0.1`.
- `GET /api/bot/openapi.json` describes the published live routes (version, account risk summary, command palette, script reads, K-line and series reads, connection tokens and so on). Fetch the document with `X-Authorization: Bearer <JWT>` and an authorized `X-Account`. The request must satisfy the user's IP policy and the robot's account binding. Account-bound routes declare a required `X-Account` header in the document; version checks only the JWT and IP.

Both documents are OpenAPI 3.1.0, generated from the routes the server actually mounts, and their `info.version` is independent of the BanBot release.

Every HTTP error response is JSON: `{"error":{"code":"invalid_argument","field":"timeframe","message":"..."}}`. `code` is one of `invalid_argument` (400), `unauthorized` (401), `forbidden` (403), `not_found` (404), `conflict` (409), `rate_limited` (429, with `Retry-After`), `unavailable` (503) and `internal` (500). `field` names the offending input when known. MCP tools return the same `code` values with `stage` and `reason` fields.

## Access and authentication

- Development WebUI: `bot web --host 127.0.0.1 --port 8000`. Binding to `0.0.0.0` or `::` requires `--password`; Basic Auth uses username `banbot`. The UI can edit strategy files and build code.
- Live Dashboard: enabled by `api_server`, with users and account roles configured there. `enable: true` requires a non-empty `api_server.jwt_secret_key` (the JWT signing key; keep it secret), otherwise startup is refused. Its authentication is separate from development Basic Auth. Login has built-in brute-force protection: failures are counted per IP and per username, 5 failures lock for 30 seconds with exponential backoff (capped at 1 hour), and a locked client gets 429 with `Retry-After` even with the right password. `api_server.pow_captcha` enables the built-in proof-of-work captcha (see below) and `api_server.turnstile` enables Cloudflare Turnstile; the two are mutually exclusive (`GET /api/auth_options` reports whether it is on and the site key, the login body carries `turnstile_token`, and login is refused when Cloudflare is unreachable). Behind a reverse proxy set `api_server.trusted_proxy_header`, otherwise all users share the proxy IP counters. Use a random `jwt_secret_key` of at least 32 characters; shorter values log a warning.
- Live `/api/kline`, `/api/kline/csv/upload` and `/api/ws` require a JWT by default; a WebSocket handshake may carry the token as `bearer.<JWT>` in `Sec-WebSocket-Protocol`. With `api_server.allow_unauthenticated_chart_api: true` these three route groups are not authenticated; keep the default for remote deployments or authenticate at a reverse proxy.

#### Login captcha: built-in proof of work (PoW)

Enable with `api_server.pow_captcha.enable: true`. It needs no registration and no outside network, and it is the default in exported live packages. It is mutually exclusive with `turnstile` (enabling both refuses to start).

- It does **not prove the visitor is human**. Before each login attempt the client must spend a little CPU time solving a hash puzzle, so every password guess costs the attacker compute. It only raises the cost of brute force and cannot stop a targeted attacker with real compute. Use it together with the login lockout, a strong access key and HTTPS. A password sent over plain HTTP can be sniffed, so put the dashboard behind an HTTPS reverse proxy.
- Config: `max_number` (default 300000, range 1000-5000000), `ttl_seconds` (default 120, range 30-600), `challenge_per_minute` (challenges per IP per minute, default 30).
- `GET /api/auth_options` returns `{"captcha":"none|pow|turnstile","turnstile":{"enabled":false,"site_key":""},"pow":{"enabled":true,"max_number":300000}}`.
- `GET /api/captcha_challenge` (public, `Cache-Control: no-store`) returns `{"algorithm":"SHA-256","challenge":"<hex sha256(salt+number)>","maxnumber":300000,"salt":"<32 hex>?expires=<unix seconds>&","signature":"<hex hmac-sha256(secretKey, challenge)>"}`. The server draws `number` in `[0,maxnumber]` at random and never returns it; issued challenges are not stored. Each IP gets `challenge_per_minute` challenges per minute, then 429 with `Retry-After`; issuing also counts toward the site-wide login limit.
- The client searches `n` from 0 to `maxnumber` for `hex(sha256(salt + decimal string(n))) == challenge`, then sends `pow_token` in the login body: standard base64 (with padding) of the JSON `{"algorithm":"SHA-256","challenge":...,"number":n,"salt":...,"signature":...}`, at most 2048 bytes.
- Verification (before the password check): the algorithm must be `SHA-256`; `signature` is recomputed with `secretKey = HMAC-SHA256(jwt_secret_key, "banbot-pow-captcha")` and compared in constant time; a missing or past `expires` in `salt` is rejected; the hash is recomputed and compared with `challenge` in constant time; `number` must be within `[0, 5000000]`; a `signature` can be used once (in-process replay set capped at 20000 entries: expired entries are dropped first, then the oldest).
- Errors: no `pow_token` gives 403 with the error envelope `message` `captcha_required: pow_token is required`; a failed check (bad signature, expired, wrong number, replay) gives 403 with `message` `captcha_failed: captcha verification failed`. Captcha failures are not counted as password failures but do count toward the site-wide limit.
- Adaptive difficulty: when issuing, an IP with recent failures (within `login_guard.window_seconds`) gets `maxnumber` multiplied by `2^n` (at most 8x and never above 5000000), where `n = min(3, lockouts so far + failures in the window // ceil(max_failures/2))`. With defaults, 3 failures give 2x, one lockout gives 2x, then 4x and 8x; it resets when the IP is idle for the window or logs in successfully. Normal users are unaffected.

See [Quick start](../guide/quick_local.md) and [Live trading](../guide/live_trading.md) for setup. Development backtest tasks launch child processes; task arguments currently split on spaces, so avoid spaces in associated input/output paths.
