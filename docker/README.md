# Docker

| File | Purpose |
|---|---|
| `Dockerfile` | Bot image: clones `banstrats`, installs QuestDB, builds the strategy binary and runs `./bot init` |
| `base/` | Phased build: a reusable base image with dependencies, see [base/README.md](base/README.md) |
| `bot.yml` | Compose file for the bot container (ports 8000/8001, data under `/ban`) |
| `db.yml` | Compose file for a standalone QuestDB |
| `gateway.Dockerfile`, `gateway.compose.yml`, `gateway.example.json` | MCP gateway image, Compose service and sample configuration, see [gateway.md](gateway.md) |

## Build the bot image

Run in this directory:

```shell
docker build --no-cache -t banbot/banbot .
```

For faster repeated builds use the phased build in [base/README.md](base/README.md).
