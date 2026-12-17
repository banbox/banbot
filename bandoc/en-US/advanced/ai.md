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

Model settings live under `llm_models` and support inheritance, environment substitution, timeouts and concurrency limits; see [Configuration](../guide/configuration.md). The browser assistant (`web/agent`) and the `inspect` command use them, taking the first valid entry in key order.

Ordinary backtest and live entry points do not automatically call LLMs. Adding configuration alone does not create predictions or trading signals. External requests have latency and may fail; the caller controls timeouts, retries and delivery of results to strategies. Do not assume external model responses repeat identically in a backtest rerun.
