# banbot 文档索引

面向用户的完整文档在 [docs.banbot.site](https://docs.banbot.site/)（源码见 [bandoc/](../bandoc/README.md)，中英文两份）。本目录是仓库内的开发者与 AI 参考资料。

## 项目总览与模块文档

从 [project/README.md](project/README.md) 开始：项目整体概况（含分层架构与核心数据流），以及 `project/` 下按模块拆分的实现文档（文件地图、核心类型、关键流程、修改指南、已知限制）。

## AI 知识库（附给 AI 对话即可生成策略）

| 文件 | 内容 |
|------|------|
| [kb_ts_cn.md](../kb/kb_ts_cn.md) / [en](../kb/kb_ts_en.md) | 时序策略引擎（`engine: time_series`）接口与规则 |
| [kb_factor_cn.md](../kb/kb_factor_cn.md) / [en](../kb/kb_factor_en.md) | 截面因子 / 多因子策略（`engine: factor`） |
| [kb_statarb_cn.md](../kb/kb_statarb_cn.md) / [en](../kb/kb_statarb_en.md) | 统计套利、配对策略与研究运行合同 |
| [kb_script_cn.md](../kb/kb_script_cn.md) / [en](../kb/kb_script_en.md) | 嵌入式 JS 脚本（goja）槽位与契约 |

## AI 操作 Banbot（skills 与用户指南）

| 文件 | 内容 |
|------|------|
| [kb/skills/](../kb/skills/) | 18 个内置工作流 skill（`<名>_en.md` 默认、`<名>_cn.md` 中文；接入、连接、路由、写操作确认、巡检、复盘、排障、上线检查、模拟盘毕业核对、研究、反方评审、优化、因子、数据维护、实盘、脚本编写与运维、策略迁移），经 `list_skills`/`get_skill` 提供，并由 `go run ./packaging/mcp` 生成 Claude 插件与独立 skills |
| [packaging/mcp/README.md](../packaging/mcp/README.md) | 插件与独立 skills 的分发、再生成与校验 |
| [bandoc 用户指南](../bandoc/zh-CN/advanced/ai_operate.md) | 面向零基础用户的“用 AI 操作 Banbot”指南（中英文） |

知识库文件位于 `kb/` 目录，并通过 `go:embed` 内置于 Go 包 `github.com/banbox/banbot/kb`，可在代码中读取：

```go
// 第一个参数 "cn" | "en"；其后至少一个主题名："ts" | "factor" | "statarb" | "script"
text, err := kb.GetKB("cn", "ts", "factor")
```

## 架构与实现

| 文件 | 内容 |
|------|------|
| [architecture.md](architecture.md) | 当前架构摘要：分层、所有权与横切规则、守卫、有意保留的设计 |
| [arch_review/](arch_review/progress.md) | 重构记录：各波任务与结果（[progress.md](arch_review/progress.md)；最终记录与破坏性变更表 [SUMMARY.md](arch_review/SUMMARY.md)） |
| [upgrading.md](upgrading.md) | 升级说明：v1.0.15 → v1.1.0 的不兼容项、启动拒绝、AI 功能，以及账本金额精度、启动检查脚本、合约与期权数量单位 |
| [integration/bansite_requests_status.md](integration/bansite_requests_status.md) | bansite 对接请求的处理状态（命令、接口与文档位置） |
| [cn_markets/](cn_markets/readme.md) | 国内股票/期货的数据源、柜台接入（[ctp.md](cn_markets/ctp.md)）与期货交易规则（[future.md](cn_markets/future.md)）（参考资料） |
| [banio.md](banio.md) | BanIO TCP 通信层：消息、线协议（wire）与 `Values` 类型编码、连接与请求等待 |
| [contribute.md](contribute.md) | 贡献规范、守卫测试与常见开发问题（性能分析、发版、UI 开发） |

WebUI（SvelteKit）的结构、路由与约定见 [web/ui/README.md](../web/ui/README.md)；QuestDB / TimescaleDB 双后端与 WAL 规则、运行时所有权、多市场架构见 [project/](project/README.md) 的 01–03 章。

## 时序数据

| 文件 | 内容 |
|------|------|
| [series_usage.md](series_usage.md) | 任意时序数据的使用：定义、读写、订阅、派生序列（表达式） |
| [custom_data.md](custom_data.md) | 任意时序数据的内部架构：`DataSeries` 模型、存储映射（TimescaleDB/QuestDB）、数据源接口与运行时主链路 |

## 因子与统计套利

| 文件 | 内容 |
|------|------|
| [factor_expression_guide.md](factor_expression_guide.md) | 表达式与 Go builder 使用指南 |
| [factor_indicators.md](factor_indicators.md) | 因子图内置技术指标（`factor/expr` 测试校验其覆盖注册表） |
| [factor_portfolio_guide.md](factor_portfolio_guide.md) | 组合、换仓与持仓生命周期 |
| [factor_research_extensions.md](factor_research_extensions.md) | 研究扩展与原生 Go 接口 |

表达式编译原理、因子实盘与统计套利运行见 [project/07_factor_engine.md](project/07_factor_engine.md) 与 bandoc 的因子、统计套利、共享账户指南。

## 配置、运维与参考

| 文件 | 内容 |
|------|------|
| [config.yml](config.yml) | 完整配置参考模板 |
| [config.schema.json](config.schema.json) | 由配置结构体生成的 JSON Schema |
| [check_bot.sh](check_bot.sh) | 机器人存活检查脚本（crontab + `mail`，用法见 [bandoc 实盘指南](../bandoc/zh-CN/guide/live_trading.md)） |
| [aifea.proto](aifea.proto) | AI 特征 gRPC 协议（生成 `data/feaserver`） |
| [ulcer_metrics_sources.md](ulcer_metrics_sources.md) | Ulcer Index / UPI 公式依据 |

## 维护约定

- 文档描述当前实现；一次性方案、实施记录、评审记录不入库（历史查 git log）。
- 不在文档中写版本验证流水账，也不用「某日更新」类章节。
