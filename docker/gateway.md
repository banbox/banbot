# MCP gateway with Docker Compose

From the repository root, create a private directory outside the build context
and use the sample gateway configuration.

```sh
export BANBOT_GATEWAY_DIR="$(mktemp -d)"
cp docker/gateway.example.json "$BANBOT_GATEWAY_DIR/gateway.json"
```

Set the node's HTTPS origin in `gateway.json` and provision `tokens.json` with
your gateway client token registry. An empty registry lets the gateway start
with no client access. For the file-based node credential shown in the example,
generate a random token and configure the node to accept the same value.

```sh
(umask 077; printf '%s\n' '{"tokens":[],"revoked_sha256":[]}' > "$BANBOT_GATEWAY_DIR/tokens.json")
(umask 077; openssl rand -hex 32 > "$BANBOT_GATEWAY_DIR/paper-eu.token")
```

Each node credential must be random and at least 32 characters long. For an
environment-based node credential, replace the node's `token_file` field with
`token_env` and pass that variable to the gateway service environment through a
local Compose override. Configure exactly one credential source per node.

Restrict the directory and files to the operator and the gateway process. The
image runs as UID/GID `65532:65532`, which needs permission to traverse the
directory and read its files through the bind mount. On rootful Linux without
user namespace remapping, an operator who owns the files can grant access via
group ownership and group permissions.

```sh
sudo chgrp 65532 "$BANBOT_GATEWAY_DIR" "$BANBOT_GATEWAY_DIR"/*
chmod 0750 "$BANBOT_GATEWAY_DIR"
chmod 0640 "$BANBOT_GATEWAY_DIR"/*
docker compose -f docker/gateway.compose.yml up --build
```

Compose publishes `127.0.0.1:8010` and mounts the directory read-only. The
example sets `"behind_trusted_proxy": true` so the listener can bind to
`0.0.0.0:8010` inside the container. Keep the host port loopback-only and
allow only trusted services on the container network. Outside Docker, the
gateway defaults to a numeric loopback listener. Enable the proxy setting
for other bind addresses only when deployment networking restricts access to
the trusted proxy.

For atomic client credential rotation, create the replacement `tokens.json` in the
same host directory with the correct permissions, then rename it over the old
file. The directory mount lets the gateway open the replacement by name.

## Client access

On the robot, merge this into the existing `api_server` configuration. Give
the robot a copy of `paper-eu.token` through its secret store. The `paper`
account must be the runtime's bound account.

```yaml
api_server:
  enable: true
  mcp:
    gateway_read:
      token_file: /run/secrets/paper-eu.token
      grants:
        observer: [paper]
```

Generate the client bearer outside the gateway mount. For an initial test
registry, the following creates one 30-minute grant. Run it before setting
the container's group-read permissions above.

```sh
BANBOT_CLIENT_DIR="$(mktemp -d)"
(umask 077; openssl rand -hex 32 > "$BANBOT_CLIENT_DIR/client.token")
python3 - "$BANBOT_CLIENT_DIR/client.token" "$BANBOT_GATEWAY_DIR/tokens.json" <<'PY'
import hashlib
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

bearer = Path(sys.argv[1]).read_bytes().strip()
registry = Path(sys.argv[2])
now = datetime.now(timezone.utc)
record = {
    "sha256": hashlib.sha256(bearer).hexdigest(),
    "subject": "observer",
    "audience": "banbot-mcp",
    "issued_at": now.isoformat(),
    "expires_at": (now + timedelta(minutes=30)).isoformat(),
    "grants": {"paper-eu": ["paper"]},
}
os.umask(0o077)
replacement = registry.with_suffix(".new")
replacement.write_text(json.dumps({"tokens": [record], "revoked_sha256": []}))
replacement.replace(registry)
PY
```

Configure the client for Streamable HTTP at `http://127.0.0.1:8010/api/mcp`
and set its `Authorization` bearer from `client.token`. Place an HTTPS reverse
proxy in front of the gateway for remote access. To revoke a bearer, add its
lowercase hex digest to `revoked_sha256` or remove the record, then replace the
registry atomically while preserving the container's read access. After the node
loads a changed grant, its next authorization denial invalidates cached data for
that subject and account. Every cache hit requires live authorization from the node.

Use the top-level `source.next_cursor` as `before_id` to fetch the next order
page. A `null` cursor marks the final page. The response includes `data_at`
for the node's read time and `updated_at` for the gateway's fetch time. Cached
results retain both timestamps. Older nodes return fresh responses with
`data_at: null`. Gateway tool errors include the
standard MCP error code and retry fields.

## Robots that dial out (reverse registration)

A robot behind NAT cannot be reached by the gateway. Let it connect out instead:
the gateway then needs no `nodes` entry (the example keeps one pull node; remove
it if you only use registered robots, but keep `node_token_file`).

Issue one node token per robot on the host (the container mounts the directory
read-only). The command prints the secret once and stores only its digest.

```sh
banbot mcp gateway node-token issue --file "$BANBOT_GATEWAY_DIR/node-tokens.json" \
  --node-id paper-eu --account paper --label "Paper EU" \
  --dashboard-url https://paper-eu.example.net --days 90
```

On the robot (it must run bound to exactly one account; run one process per
account for multi-account setups), store the token in a secret file and add:

```yaml
api_server:
  enable: true
  mcp:
    gateway_link:
      enable: true
      url: wss://gateway.example.net
      node_id: paper-eu
      label: Paper EU
      token_file: /run/secrets/paper-eu.nodetoken
      dashboard_url: https://paper-eu.example.net
      # write_actions: [set_trading_switch, close_order]   # optional, see below
```

Revoke with `banbot mcp gateway node-token revoke --file ... --node-id paper-eu`;
a connected robot is disconnected within about five seconds. The reverse proxy
must pass WebSocket upgrades on `/api/node/ws`, keep idle connections open for
at least 60 seconds and not buffer them.

Client tokens may live up to `max_token_hours` (default 24, at most 720). Add
`pairing_file`, `public_url` and `admin_token_file` to let people connect an Agent
with a one-time code instead of copying tokens:

```sh
banbot mcp gateway pair --config "$BANBOT_GATEWAY_DIR/gateway.json" --level read --client claude-code
```

Restrict `POST /api/connect/code` (admin token) to the operator network at your proxy.

### Approval requests through the gateway

A client token record may add `"write_actions": {"paper-eu": ["set_trading_switch"]}`.
The robot must also list the action in `gateway_link.write_actions`. The gateway
only files an approval request as the local principal `gateway:<subject>`; create
a matching `api_server.users` entry named `gateway:<subject>` (no password, role
without admin) and an `approvals.rules` rule with that `principal`. A local
administrator still approves in the robot dashboard.

