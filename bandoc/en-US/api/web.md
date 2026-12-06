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

## Read-only OpenAPI

- `GET /api/dev/openapi.json` describes the strategy catalog and series coverage queries. When the dev server uses `--password`, send Basic Auth with username `banbot`. Passwordless access requires a loopback listener and a loopback request host such as `localhost` or `127.0.0.1`.
- `GET /api/bot/openapi.json` describes the version and account risk summary. Fetch the document with `X-Authorization: Bearer <JWT>` and an authorized `X-Account`. The request must satisfy the user's IP policy and the robot's account binding. Risk summary also checks the account. Version checks the JWT and IP.

Both documents use OpenAPI 3.0.3. The independent `info.version` starts at `1.0.0`. Breaking changes increment the major version, compatible additions increment the minor version, and documentation corrections increment the patch version.

## Access and authentication

- Development WebUI: `bot web --host 127.0.0.1 --port 8000`. Binding to `0.0.0.0` or `::` requires `--password`; Basic Auth uses username `banbot`. The UI can edit strategy files and build code.
- Live Dashboard: enabled by `api_server`, with users and account roles configured there. `enable: true` requires a non-empty `api_server.jwt_secret_key` (the JWT signing key; keep it secret), otherwise startup is refused. Its authentication is separate from development Basic Auth. Login has built-in brute-force protection: failures are counted per IP and per username, 5 failures lock for 30 seconds with exponential backoff (capped at 1 hour), and a locked client gets 429 with `Retry-After` even with the right password. `api_server.pow_captcha` enables the built-in proof-of-work captcha (see below) and `api_server.turnstile` enables Cloudflare Turnstile; the two are mutually exclusive (`GET /api/auth_options` reports whether it is on and the site key, the login body carries `turnstile_token`, and login is refused when Cloudflare is unreachable). Behind a reverse proxy set `api_server.trusted_proxy_header`, otherwise all users share the proxy IP counters. Use a random `jwt_secret_key` of at least 32 characters; shorter values log a warning.
- Live `/api/kline`, `/api/kline/csv/upload` and `/api/ws` routes sit outside the JWT group. Restrict listening or authenticate through a reverse proxy for remote access; Dashboard login does not protect every route.

#### Login captcha: built-in proof of work (PoW)

Enable with `api_server.pow_captcha.enable: true`. It needs no registration and no outside network, and it is the default in exported live packages. It is mutually exclusive with `turnstile` (enabling both refuses to start).

- It does **not prove the visitor is human**. Before each login attempt the client must spend a little CPU time solving a hash puzzle, so every password guess costs the attacker compute. It only raises the cost of brute force and cannot stop a targeted attacker with real compute. Use it together with the login lockout, a strong access key and HTTPS. A password sent over plain HTTP can be sniffed, so put the dashboard behind an HTTPS reverse proxy.
- Config: `max_number` (default 300000, range 1000-5000000), `ttl_seconds` (default 120, range 30-600), `challenge_per_minute` (challenges per IP per minute, default 30).
- `GET /api/auth_options` returns `{"captcha":"none|pow|turnstile","turnstile":{"enabled":false,"site_key":""},"pow":{"enabled":true,"max_number":300000}}`.
- `GET /api/captcha_challenge` (public, `Cache-Control: no-store`) returns `{"algorithm":"SHA-256","challenge":"<hex sha256(salt+number)>","maxnumber":300000,"salt":"<32 hex>?expires=<unix seconds>&","signature":"<hex hmac-sha256(secretKey, challenge)>"}`. The server draws `number` in `[0,maxnumber]` at random and never returns it; issued challenges are not stored. Each IP gets `challenge_per_minute` challenges per minute, then 429 with `Retry-After`; issuing also counts toward the site-wide login limit.
- The client searches `n` from 0 to `maxnumber` for `hex(sha256(salt + decimal string(n))) == challenge`, then sends `pow_token` in the login body: standard base64 (with padding) of the JSON `{"algorithm":"SHA-256","challenge":...,"number":n,"salt":...,"signature":...}`, at most 2048 bytes.
- Verification (before the password check): the algorithm must be `SHA-256`; `signature` is recomputed with `secretKey = HMAC-SHA256(jwt_secret_key, "banbot-pow-captcha")` and compared in constant time; a missing or past `expires` in `salt` is rejected; the hash is recomputed and compared with `challenge` in constant time; `number` must be within `[0, 5000000]`; a `signature` can be used once (in-process replay set capped at 20000 entries: expired entries are dropped first, then the oldest).
- Errors: no `pow_token` gives 403 `captcha_required: pow_token is required`; a failed check (bad signature, expired, wrong number, replay) gives 403 `captcha_failed: captcha verification failed`. Captcha failures are not counted as password failures but do count toward the site-wide limit.
- Adaptive difficulty: when issuing, an IP with recent failures (within `login_guard.window_seconds`) gets `maxnumber` multiplied by `2^n` (at most 8x and never above 5000000), where `n = min(3, lockouts so far + failures in the window // ceil(max_failures/2))`. With defaults, 3 failures give 2x, one lockout gives 2x, then 4x and 8x; it resets when the IP is idle for the window or logs in successfully. Normal users are unaffected.

See [Quick start](../guide/quick_local.md) and [Live trading](../guide/live_trading.md) for setup. Development backtest tasks launch child processes; task arguments currently split on spaces, so avoid spaces in associated input/output paths.
