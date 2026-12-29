---
title: "Banbot 使用指南"
---

banbot是一个高性能、易用、多品种、多策略、多周期、多账户的事件驱动交易机器人。支持回测、超参数调优和实盘交易。
支持加密货币、股票、期货、外汇等多个市场，可通过WebUI查看机器人。

:::danger[免责声明]
本软件仅用于研究和教育目的，请勿投入超过您承受能力的资金。使用本软件风险自负。作者和所有关联方对您的交易结果不承担任何责任。  

请先进行充分回测、滚动测试、模拟实时交易后，再考虑小金额运行交易机器人，在了解其工作原理以及应预期的利润/损失之前，不要投入资金。  

我们强烈建议您具备基本的golang编程知识，以及通过阅读源代码了解机器人的运行机制。
:::

## 按目标阅读

| 您要做什么 | 阅读入口 |
| --- | --- |
| 了解从安装到实盘与 AI 协作的完整路径 | [典型使用流程](./workflow.md) |
| 安装并完成第一次回测 | [快速开始](./quick_local.md)、[配置](./configuration.md)、[回测](./backtest.md) |
| 编写 Go 时序策略或接入自定义数据 | [初始化项目](./init_project.md)、[自定义策略](./strat_custom.md)、[自定义时序数据](./custom_data.md) |
| 同时研究多个市场（股票、期货、外汇、债券等） | [多市场配置](./multi_market.md)、[交易日历与时段](./calendar_sessions.md)、[交易规则](./trading_rules.md)、[复权](./adjustment.md)、[公司行为](./corp_actions.md)、[基本面](./fundamentals.md)、[品种池](./universe.md)、[连续合约](./continuous_futures.md)、[期权与债券](./options_bonds.md)、[回测报告](./reports.md) |
| 从 v0.9.x 升级到 v1.0 | [从 v0.9.x 升级](./upgrade_0_4.md) |
| 研究截面因子、配对与组合 | [多因子与截面](./factor.md) |
| 运行模拟盘、实盘与共享账户 | [实时交易](./live_trading.md) |
| 管理数据库与历史行情 | [数据库](./database.md)、[数据工具](../advanced/kline_tools.md) |
| 查询命令与开发接口 | [命令行](./bot_usage.md)、API |

## 主要特征
* 高性能：Go 与 banta 缓存指标计算状态；实际耗时取决于策略、数据、周期及品种规模
* 易用：一个版本的策略，同时支持回测、模拟实时交易和实盘
* 灵活：自由组合不同的品种、策略和时间周期
* 事件驱动：按数据可见时间执行；自定义数据仍需正确提供发布时间和修订信息，避免未来数据泄漏
* 规模化：可将一批策略同时应用到多个交易所账户
* 超参数调优：支持bayes/tpe/random/cmaes/ipop-cmaes/bipop-cmaes
* 品种池：过滤器与定时刷新（回测按回测时钟刷新；默认 Hub 实盘/模拟盘的品种在启动时固定），见[品种管理器](./pair_filters.md)
* websocket：交易所逐笔交易+订单簿数据
* 指标库：内置[banta](https://github.com/banbox/banta)高性能指标库，您可基于其快速开发自定义指标
* 任意时序数据：K 线扩展列、第三方序列及类型/NULL 语义统一传递，见[自定义数据](./custom_data.md)
* 双策略引擎：时序回调、多因子截面组合、配对统计套利及混合 events 回放，见[因子指南](./factor.md)
* 时序策略：按品种的主/辅助周期事件回调，见[自定义策略](./strat_custom.md)
* 多因子与截面：多因子排序、组合构建与研究，见[多因子与截面](./factor.md)
* 统计套利与 carry：配对/价差策略，含同交易所现货-永续 carry，见[统计套利](./statarb.md)
* 内置衍生品数据：`funding_rate`（资金费率）、`open_interest`（持仓量与多空比）及标记/指数/溢价 K 线，见[自定义数据](./custom_data.md)
* 高级订单：限价/触发入场、交易所端止损止盈、跟踪止损，见[自定义策略](./strat_custom.md)
* LLM 扩展：提供可由策略项目主动调用的模型管理库，见[AI](../advanced/ai.md)
* AI 接入（MCP）：`bot web` 默认在 `127.0.0.1:8001/api/mcp` 提供开发端 MCP，Claude Code、Codex、Cursor 等可一句话配对，分只读/操作/交易三档权限，见[用 AI 操作 Banbot](../advanced/ai_operate.md)、[MCP 接入指南](../advanced/mcp.md)
* 脚本：沙箱 JS 脚本用于研究和实盘信号通知，见[实时交易](./live_trading.md)

## WebUI
用于策略编辑、数据管理、回测、优化、任务中心和模拟盘部署，并内置 AI 助手与「连接 AI」。流程概览见[典型使用流程](./workflow.md)。`bot web` 默认本机 `127.0.0.1:8000`，可不设密码；绑定 `0.0.0.0` 或 `::` 必须传 `--password`（Basic Auth 用户名为 `banbot`）。

在设置页的“主题”中可切换亮色、暗色或跟随系统，偏好保存在浏览器本地。

![image](https://docs.banbot.site/uidev.gif)

## Dashboard UI
用于管理实盘机器人，推荐部署在离交易所更近的服务器，需密码访问。启用 `api_server` 时必须设置非空的 `api_server.jwt_secret_key`，否则拒绝启动；顶部栏可切换主题。

![image](https://docs.banbot.site/dashboard.gif)

## 支持的交易所
基于[banexg](https://github.com/banbox/banexg)提供的统一接口，行情与交易场所以注册名（场所 id）在 `markets` 中引用，见[配置](./configuration.md#市场、场所与账户)与[多市场](./multi_market.md)。

> 我们支持了[agent工作流脚本](https://github.com/banbox/banexg/blob/main/docs/dev_exg.py)，可基于codex/claude code的实现交易所自动化开发对接。如果您有其他交易所需求，并且有一定开发经验，可使用此脚本快速完成开发。

| 能力 | 场所 id |
| --- | --- |
| 行情与下单 | `alpaca` `aster` `backpack` `binance` `bingx` `bitget` `bybit` `coinbase` `cryptocom` `ctrader` `deribit` `dydx` `edgex` `extended` `gate` `grvt` `htx` `hyperliquid` `ig` `kis` `kraken` `kucoin` `lighter` `longbridge` `mexc` `oanda` `okx` `pacifica` `paradex` `saxo` `tiger` `tqsdk` `tradovate` `webull` `zerodha` |
| 仅行情与参考数据 | `china` `databento` `eodhd` `massive` `tushare` `ustreasury` |

数据查询和历史回测的市场能力由 banexg 适配器决定。默认 Hub 实时执行接受 `prod`/`test`/`dry_run` 账户，现货、股票、线性与反向合约按品种注册；单腿期权与债券受支持（见[期权与债券](./options_bonds.md)）；多腿期权、反向期权与实物交割期货被拒绝，见[共享账户与 Hub](./execution.md)。符号命名示例不代表所有交易所都支持该市场。各场所提供的数据、品种与交易能力以 banexg 对应适配器的说明为准。

## 技能要求
* Linux/Windows基本操作（环境变量、命令行、编辑配置文件）
* golang语言基础（[快速入门](https://go.dev/tour/welcome/2)）
* 量化交易基础知识

:::tip[tip]
建议您通过DeepSeek快速学习相关基础知识
:::

## 安装要求
### 硬件要求
* CPU：2核
* 内存：2GB
* 磁盘：10GB

**本地策略研究**推荐不低于上面配置。

**实盘部署**推荐直接使用上面配置的linux云服务器。

:::tip[tip]
以上可作为小规模试用的起点。多品种、多账户、因子面板和长区间回放的内存、存储需求取决于数据规模，应按实际负载评估。
:::

## Q & A
**策略项目和banbot有什么区别？我需要拉取banbot源代码吗？**

您不需要拉取banbot的源码，只需在您的策略项目中通过`go get`引用banbot最新版本即可。  
策略项目就是您维护所有策略代码的go项目，也是直接用来`go build`编译为单个可执行文件的地方。

**文档看不明白怎么办？**

您可下载此文档的[github仓库](https://github.com/banbox/bandoc/)，然后使用cursor打开，在chat中@codebase，提问你想知道的任意内容；cursor将会结合文档的所有内容，对您做出更容易理解的解释。

**[更多常见问题](./faq.md)**

## 社区支持
欢迎加入群聊，交流问题、经验、灵感和策略。  
扫描微信绿色二维码请备注banbot。
<p style="display:flex;gap:20px;justify-content:center">
<img style="width:180px" src="/img/wechat_banbot.jpg"/>
<img style="width:180px" src="/img/telegram_banbot.png"/>
<img style="width:180px" src="/img/discord_banbot.png"/>
</p>

### 社群链接
[Discord服务器](https://discord.com/invite/XXjA8ctqga)

[telegram群组](https://t.me/banbot_quant)

## 多因子与截面引擎

Banbot 支持 time_series 和 factor 双引擎：前者按品种事件驱动，后者每轮冻结 Universe，计算多列因子、截面变换和组合目标。两者可在同一 run_policy 中组合，省略 engine 保持时序行为。

参见[多因子与截面指南](./factor.md)和因子 API。
