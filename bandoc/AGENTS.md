# BanBot 文档项目概述

## 项目整体概述
BanBot文档项目旨在为BanBot量化交易机器人的用户和开发者提供全面的中英文技术和使用参考。文档内容涵盖了从快速入门、安装部署到核心API、高级功能和开发指南等各个方面，帮助用户更好地理解和使用BanBot。`en-US/` 与 `zh-CN/` 文件结构、页面标题层级及代码标识符保持一致，修改一侧须同步另一侧。

## 文件索引

### `zh-CN/` (中文文档)
- index.md: 中文文档首页，介绍BanBot的高性能、易用性、灵活性等特点。

### `zh-CN/advanced/` (高级功能)
- ai.md: 介绍如何结合AI/机器学习工具，通过gRPC实现高级交易策略。
- custom_cmd.md: 指导用户如何注册自定义终端命令，并介绍了内置的数据验证和报告生成工具命令。
- kline_tools.md: 介绍K线数据管理工具，包括下载、导入、导出、删除和纠正K线数据。
- ai_operate.md: 面向零基础用户的“用 AI 操作 Banbot”指南：一句话连接、示例对话、权限三档、真实账户开关与紧急停止。
- ai_connect.md: 模拟盘接入 AI 客户端的最短步骤（`bot init`、`bot mcp setup/connect/status`），其命令由 `cli/ai_connect_docs_test.go` 执行。
- mcp.md: MCP 接入指南（stdio/HTTP/网关、客户端安装与体检）。

### `zh-CN/guide/` (使用指南)
- multi_market.md: 多市场配置：markets/venues/accounts、行情场所与下单场所、基准货币与汇率、按配置切换市场。
- calendar_sessions.md: 交易日历与时段：时段类型、日历来源、按日历分桶与策略侧的时段查询。
- trading_rules.md: 交易规则：各市场 profile 的手数、T+N、涨跌停、做空、费用，分层解析与覆盖方式。
- paper_matrix.md: 模拟盘（dry_run、受管模拟盘）与回测的能力矩阵：A 股/港股/期货/加密的订单类型、做空、T+N、手数、涨跌停、时段、费用、保证金、资金费、换月与公司行为，及两种模式的已知差异。
- adjustment.md: 复权：none/pre/post、重新锚定与预热重放、原始价执行。
- corp_actions.md: 公司行动：分红、拆股等的存储、账本处理与策略事件。
- fundamentals.md: 时点（PIT）基本面：财报与估值表、FinSub 读取与同步。
- universe.md: 品种池：producer、排序、过滤器、优先级与刷新。
- continuous_futures.md: 连续合约与自动移仓：换月表、roll 配置、持仓策略与到期保护。
- options_bonds.md: 期权与债券：回测，以及实盘与 dry_run 账户的单腿期权与债券；多腿、组合保证金与反向期权类型化拒绝；规则数据与限制。
- reports.md: 报告口径：交易日、基准货币换算与年化。
- upgrade_guide.md: 升级指南：`tool config-upgrade` 升级配置、`tool migrate-strategy` 迁移策略源码，及需要人工决定的条目。
- upgrade_1_1.md: 从 v1.0.15 升级到 v1.1.0：升级步骤、不兼容变化、行为变化、新增配置与命令、AI 功能、需核对的已修复问题。
- upgrade_0_4.md: 从 v0.9.x 升级到 v1.0：配置、策略 API、数据库迁移与回退、接口载荷、命令行的变化与升级检查清单。
- strat_api_migration.md: 策略 API 迁移对照表（TradeStrat 拆为 Spec/Handlers、单一 OnData 入口、选项式 Enter/Exit、strat/kit 会话函数、引擎方法移到 engine.Of(job)，作者方法按分面 Orders/Feeds/Facts/Wallet 分组、JS 适配器移到 script/stratjs）。
- strat_project_upgrade.md: 实战升级一个 v0.9.x 策略项目：预览与应用迁移、升级依赖、手工改写对照（品种、工具函数、数据源、因子拆包、入口命令、测试）、配置校验、与旧引擎的回测对照和预期差异、常见问题、检查清单。
- workflow.md: 典型使用流程：从安装、初始化、回测、优化到实盘、AI 协作与版本升级的完整路径，每步给出入口页面。
- basic.md: 介绍BanBot的基本概念、术语、核心组件和执行逻辑。
- bot_usage.md: 指导如何使用编译后的`bot`可执行文件，涵盖了WebUI、回测、实盘交易和各种子命令的用法。
- cli_json.md: CLI 机器可读输出契约：`--json` 信封、`tool validate-config` 问题列表、`tool config-upgrade` 与 `tool migrate-strategy` 报告、`tool db-migrate` 计划、`version`、`tool factor-analysis` 单因子分析、目录与覆盖查询、行情与参考数据读取、离线目录、导出与导入工具、JSON 行进度、致命错误行与退出码表。
- dashboard_api.md: 实盘 Dashboard 的登录、余额、账户快照与统计接口载荷：`schema_version` 版本规则、各接口字段表、golden 测试位置。
- backtest.md: 回测指南：回测引擎特点、运行方式与结果解读。
- ai_advice.md: AI 建议（实验）：`ai_advice` 段的概念与限制、开仓闸门规则、模拟盘启用方法与发给模型的数据、回测回放步骤与 `advice.json`。
- configuration.md: 详细介绍了 `banbot` 的 `yaml` 配置文件结构和所有可用选项。
- custom_data.md: 自定义时序数据：K线之外的资金费率、持仓量、指标等数据的存储与策略消费。
- execution.md: 共享账户与 Hub：时序、因子及混合策略的默认实时入口、账户账本与净额下单。
- factor.md: 多因子与截面策略：因子引擎、表达式算子、组合与持仓生命周期、回测研究与实盘接入。
- faq.md: 常见问题：升级、策略项目、密钥、WebUI 密码、命令报错、做空与部分平仓、重启、实盘与回测对比（`tool cmp-orders`）、滑点与延迟、数据可见性。
- hyperopt.md: 介绍了如何使用超参数优化功能。
- init_project.md: 指导用户如何初始化一个新的 BanBot 策略项目。
- database.md: QuestDB/TimescaleDB 两种存储后端的选择与配置、schema 自动初始化与破坏性步骤保护（`tool db-migrate`）、只读访问、只读目录与覆盖查询、跨库稳定的标的身份。
- live_trading.md: 详细介绍了如何部署 BanBot 进行实盘交易，包括编译、配置和启动机器人。
- notifications.md: 消息通知：企业微信、Telegram 和邮件等 rpc_channels 配置。
- pair_filters.md: 介绍了所有可用的交易对过滤器及其配置。
- quick_local.md: 提供了在本地环境中快速配置和运行 BanBot 的分步指南。
- roll_btopt.md: 介绍了如何使用滚动回测功能。
- start.md: 介绍了banbot：主要特性、UI支持、支持交易所、Q&A等。
- statarb.md: 统计套利与期现：配对、滚动配对、协整篮子、残差 s-score、现货永续 carry 的注册接口、配置与结果解读。
- strat_custom.md: 自定义策略：创建、实现、技术指标、自定义指标、K线预热、订阅其他时间周期K线、入场和离场、批量任务、止盈止损、高频数据订阅、http接口回调；

## 站点构建（Astro Starlight）

- `astro.config.mjs`、`sidebar.mjs`：站点配置与中英共用的侧栏（新增页面须同时加入两种语言目录与 `sidebar.mjs`）。
- `src/`：内容集合（原地读取 `zh-CN/`、`en-US/`）、remark 插件、页面标题组件、`.md` 原文端点与主题样式。
- `public/`：静态资源（`/img/...`）。页面格式约定见 `README.md`。
