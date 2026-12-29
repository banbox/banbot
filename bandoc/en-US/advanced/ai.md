---
title: "AI and external models"
---

## ML/DL through gRPC

Banbot exposes a gRPC data service:

```shell
bot tool data-server --config strategy.yml
```

The service listens on `:6789` and accepts messages up to 100 MiB by default; use `--listen host:port` and `--max-msg-mb N` to change them.

Define features in the Go strategy project, fetch them from a Python or other client and train a model. Deploy a prediction service, then have the Go strategy prepare features, call the model and generate trading intents. Your application supplies features, training, model serving and trading logic. See the example strategy project's `rpc_ai` directory for a reference.

Keep field definitions, warmup, missing values and data availability rules consistent between historical training and online inference. See [Custom time-series data](../guide/custom_data.md).

## LLM model configuration

Model settings live under `llm_models` and support inheritance, environment substitution, timeouts and concurrency limits; see [Configuration](../guide/configuration.md). The browser assistant (`web/agent`) and the `inspect` command use them. The assistant defaults to the first entry in key order that can chat and lets you choose another one in its panel; `inspect` takes the first valid entry.

Set `api_type` to `openai` (default, any OpenAI-compatible endpoint), `glm-plan`, or `anthropic` for the native Claude API:

```yaml
llm_models:
  claude:
    api_type: anthropic
    name: your-claude-model-id
    api_key: ${ANTHROPIC_API_KEY}
    price_in: 2          # USD per million tokens, optional
    price_out: 10
    price_cache_read: 0.1
    knowledge_cutoff: "2026-01-31"
```

`anthropic` entries serve one-off structured (JSON Schema) calls only; streaming chat is not implemented. The browser assistant lists them as unavailable and picks the first other entry; `inspect` cannot use them. `price_in` and `price_out` must both be set for call costs to be estimated.

The assistant keeps conversations on the server, can follow up on finished backtests with read-only tools and shows the sources of each answer; see [Browser assistant](mcp.md). `agent_share_trading_data` and `agent_share_strategy_source` on a model entry control what private data that model receives; both default to `false`.

Ordinary backtest and live entry points do not automatically call LLMs. Adding configuration alone does not create predictions or trading signals. External requests have latency and may fail; the caller controls timeouts, retries and delivery of results to strategies. Do not assume external model responses repeat identically in a backtest rerun.
