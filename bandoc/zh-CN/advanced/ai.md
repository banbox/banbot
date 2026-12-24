---
title: "AI 与外部模型"
---

## ML/DL 与 gRPC

Banbot 提供 gRPC 数据服务入口：

```shell
bot tool data-server --config strategy.yml
```

默认监听 `:6789`，收发消息上限 100 MiB；可用 `--listen host:port` 与 `--max-msg-mb N` 修改。

在 Go 策略项目中定义特征，由 Python 等客户端获取数据并训练模型；自行部署预测服务后，由 Go 策略准备特征、调用模型并生成交易意图。特征、训练、模型服务和策略决策需要由您的项目实现。可参考示例策略项目的 `rpc_ai` 目录。

历史训练与在线推理应使用相同字段、预热、缺失值和数据可见时间规则。自定义数据接入见[自定义时序数据](../guide/custom_data.md)。

## LLM 模型配置

配置位于 `llm_models`，支持配置继承、环境变量替换、超时与并发限制，完整字段见[配置](../guide/configuration.md)。模型由 Web 浏览器助手（`web/agent`）和 `inspect` 命令使用，按配置键排序取第一项有效配置。

`api_type` 可选 `openai`（默认，任意 OpenAI 兼容端点）、`glm-plan`，或 `anthropic`（Claude 原生 API）：

```yaml
llm_models:
  claude:
    api_type: anthropic
    name: your-claude-model-id
    api_key: ${ANTHROPIC_API_KEY}
    price_in: 2          # 每百万 token 的美元单价，可选
    price_out: 10
    price_cache_read: 0.1
    knowledge_cutoff: "2026-01-31"
```

`anthropic` 条目只用于一次性的结构化（JSON Schema）调用，浏览器助手和 `inspect` 不能使用它，因此助手所用条目的键应排在 Claude 条目之前。`price_in` 与 `price_out` 都设置后才能估算调用费用。

普通回测和实盘入口不会自动调用 LLM；仅添加配置不会让策略自动获得预测或交易信号。外部请求存在耗时和失败，应由调用方决定超时、重试及如何将结果传回策略；不要假定回测重跑会从外部模型得到相同结果。
