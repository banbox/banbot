---
title: "典型使用流程"
---

本页按顺序串起从安装到实盘、再到 AI 协作的完整路径，每一步给出入口和详细页面。各阶段可单独使用，不必一次走完。

## 1. 安装或编译

| 方式 | 适用 | 说明 |
| --- | --- | --- |
| 自行编译策略二进制 | 编写、回测自己的策略（必需） | 在策略项目（如示例项目 [banstrats](https://github.com/banbox/banstrats)）中执行 `go build -o bot`，策略与 Banbot 编译为单个文件。见[快速开始](./quick_local.md)、[初始化项目](./init_project.md) |
| 安装通用预编译二进制 | 只需让 AI 助手接入已有服务 | Release 附带 `banbot_<tag>_<os>_<arch>` 压缩包和 `checksums.txt`，用 `scripts/install/install.sh`（Windows 用 `install.ps1`）安装。足以运行 `bot mcp connect`、`bot mcp doctor`、`bot mcp skills`，不含你的策略 |

## 2. 初始化与首次设置

1. 执行 `./bot init --datadir /path/to/bandata`，在数据目录生成 `config.yml` 和 `config.local.yml`。
2. 执行 `./bot web --datadir /path/to/bandata` 启动开发 WebUI（默认 `127.0.0.1:8000`）。运行配置或存储未就绪时，服务进入仅设置模式，研究路由、任务调度和 MCP 暂不可用，先在设置页填写数据库、交易所、市场、计价币种和回测开始日期，保存前可测试连接，保存后按提示重启。首页与设置页会显示进入该模式的原因（例如数据库不存在并给出 `createdb` 命令，或 host:port 连接被拒）。该模式不提供 MCP；`bot mcp` 会带同样的原因退出。
3. 首页的引导清单检查数据目录、数据库、本地 K 线、已编译策略和回测记录，并指向下一步。若二进制已编入时序示例策略且尚无策略配置，可直接选择示例作为首次回测策略。
4. 绑定 `0.0.0.0` 或 `::` 必须设置 `--password`（Basic Auth 用户名 `banbot`）。

详见[快速开始](./quick_local.md)、[配置](./configuration.md)、[数据库](./database.md)。

## 3. 获得策略

- **UI 编辑器**：开发端「策略」页创建和编辑 Go 策略，点击「编译」后生效。语法见[自定义策略](./strat_custom.md)；多因子与配对见[多因子与截面](./factor.md)、[统计套利](./statarb.md)。
- **AI 协助**：通过 MCP 或页面内的浏览器助手让 AI 阅读、解释并修改策略。`bot web` 默认允许本机客户端编辑策略源码和触发构建（`--mcp-write=false` 关闭）。见 [MCP 接入指南](../advanced/mcp.md)。
- **脚本**：沙箱 JS 脚本可用于研究、信号通知等，由开发端「脚本」页或 MCP 脚本工具管理，实盘信号脚本见[实时交易](./live_trading.md)。

## 4. 下载数据

在「数据」页下载所需品种和周期的 K 线，并查看覆盖范围与缺口；也可用 `bot kline down` 等命令。K 线以外的资金费率、持仓量和第三方序列见[自定义时序数据](./custom_data.md)，维护工具见[K线工具](../advanced/kline_tools.md)。

## 5. 回测

「新建回测」先预检，再提交；下载、回测和优化都在「任务中心」跟踪，状态、进度和日志集中显示。完成后在回测报告中查看概览、订单、信号与成交、收益与权益曲线，并可多选 2 至 8 个回测做对比。服务重启后失去执行者的任务显示为「已中断」，可从原配置重跑。见[回测](./backtest.md)。

## 6. 优化

在「优化」页对时序策略做超参数搜索，或使用滚动回测检验稳健性。见[超参数优化](./hyperopt.md)、[滚动优化回测](./roll_btopt.md)。

## 7. 模拟盘

已完成的回测、优化试验或选定策略可进入「模拟盘部署预览」，在预检通过后由开发端启动受管的 `dry_run` 机器人，并给出独立的 dashboard 登录链接；也可导出实盘部署包（zip）到服务器部署。模拟盘默认由机器人进程内承载 Hub；配置了 `execution.hub_socket` 时改用该外部 Hub，账户须已在其上注册。见[实时交易](./live_trading.md)、[共享账户与 Hub](./execution.md)。

## 8. 实盘

1. 启动前先做两项检查：`bot tool validate-config --for live`（静态预检）和 `bot tool check-account`（联网、只读的账户体检），见[实时交易](./live_trading.md)。
2. 启动 Hub（公共行情和账户执行），再启动 `bot trade`；配置 `api_server` 后即有实盘 Dashboard，可查看看板、订单、绩效、风控、执行状态、审计与巡检。
3. 通过 `rpc_channels` 配置企业微信、Telegram 或邮件通知，见[消息通知](./notifications.md)。
4. AI 申请的下单、交易开关和策略改动进入审批页等待你确认；真实账户默认关闭 AI 操作，需按[实时交易](./live_trading.md)中的步骤显式开启，并有紧急熔断。

先完整验证模拟盘，再考虑小金额实盘。

## 9. 与 AI 协作

- **连接**：在研究端 Web 或实盘 Dashboard 点击「连接 AI」，复制一句话粘贴给 Claude Code、Codex、Cursor 等助手即可配对，无需手改配置。见[用 AI 操作 Banbot](../advanced/ai_operate.md)。
- **三档权限**：只读（默认）、操作（小范围改动）、交易（影响资金）。令牌权限不会超过创建者权限，真实账户另有开关和审批。
- **三类 MCP 入口**：开发端（`bot web` 默认在 `127.0.0.1:8001/api/mcp`，也可用 `bot mcp` stdio）、单个实盘机器人（`api_server.mcp`）、多机器人只读/申请网关（`banbot-fleet`）。见 [MCP 接入指南](../advanced/mcp.md)。

## 10. 从旧版本升级

从 v0.9.x 升级先读[从 v0.9.x 升级](./upgrade_0_4.md)（配置、数据库迁移与回退、接口载荷、检查清单）。旧策略与旧配置不再在运行时兼容，由一条批量命令 `bot tool migrate-strategy` 一起转换（单个配置也可用 `bot tool config-upgrade`），用法见[升级指南](./upgrade_guide.md)；策略代码的逐行改写表见[策略 API 迁移](./strat_api_migration.md)。
