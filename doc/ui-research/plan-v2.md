# 第二轮实施方案：完整 UI 与 Agent 支持

依据 [UI 覆盖审计](ui-coverage.md)、[Agent 支持调研](agent-support.md)、[方案状态](proposal.md) 与四份参考框架调研。本文只记录决策与任务拆分，细节与验收标准以前两份文档对应条目为准。

## 1. 目标

1. **UI 完整**：常规用户从已安装的服务出发，在浏览器内完成「配置 → 下数据 → 写策略 → 回测 → 优化 → 模拟盘 → 监控 → 排障」，不必回到命令行或手改 YAML；专家命令保留在 CLI，由 UI 链接到文档。
2. **Agent 支持**：研究 MCP 与实盘 MCP 分离，契约稳定、安装一步完成、长任务可恢复、实盘写操作由服务端人工审批。

## 2. Agent 形态决策

| 问题 | 决策 |
| --- | --- |
| 研究与实盘是否分离 | 分离。工具目录、凭据、权限各自配置，共享 schema 与错误格式。研究分 `read` / `run` / `edit`，实盘分只读 / `operate` / `trade`，默认只读。 |
| 是否需要独立进程 | 两种都保留。本机单节点继续嵌入（`banbot mcp` stdio、`banbot web --mcp`、实盘 `/api/mcp`），零额外部署。多节点或远程使用新增独立进程 `banbot mcp gateway`：不持交易所密钥，以受限凭据连接白名单节点，先只读；网关故障不影响机器人。 |
| 性能约束 | MCP、模型、审计刷盘、通知都不进入逐 bar/tick、撮合、下单与回测热循环；只读已有快照与产物，并发、分页、超时有界。 |
| 分发形态 | `banbot mcp install/config/doctor` 生成并校验 Claude Code、Codex、Cursor 配置；仓库内提供 Claude Code 插件与 skills 包；策略项目脚手架预置 `AGENTS.md` 与只读 MCP 配置；网关提供 Docker 示例。 |
| MCP 之外 | 做：skills 与 `AGENTS.md` 模板、重点命令 `--json`、小范围 OpenAPI、MCP resources/prompts、任务进度、只读定时巡检进程、UI 内模型与 MCP 设置页。 |
| 暂不做 | A2A、完整 OAuth（网关先用短期令牌）、MCP Registry 与 `.mcpb` 发布、Python SDK、签名 Webhook。等有实际需求再评估。 |
| 实盘写操作 | 外部客户端只能拿到预览与批准编号，批准在仪表盘由人完成，模型拿不到执行凭证；加限额与白名单；只在 dry_run 验证，真实账户启用需另行验收。 |

## 3. UI 决策

做：首次检查与配置表单、统一任务中心与结果交接、模拟盘部署向导（受管启动 dry_run；实盘只生成可审阅的部署配置与检查单，不自动启动）、数据源与派生诊断、因子研究工作台、运行诊断与统一设置（含通知测试）、报告下钻与导出、全局搜索与命令面板、模型与 MCP 设置页。

不做：因子寻优与非数值网格（需要改优化核心）、多账户与多节点汇总仪表盘、系统安装与任意 Go 扩展的浏览器镜像、破坏性数据修复的 UI 入口。

## 4. 任务清单

每个任务一个 Codex 会话、一个独立 worktree 与分支 `codex/<任务名>`。性能规则：单任务相对基线不超过 5%，合并后不超过 10%，以 `scripts/perf/compare.py` 为准。

| 任务 | 内容 | 涉及核心 |
| --- | --- | --- |
| `a1-mcp-contract` | 稳定错误码与可重试标记、研究权限三级、resources 与 prompts、任务进度与跨连接恢复；补齐工具：六个核心功能的只读读取、重跑、批次、产物引用、实盘只读诊断 | 否 |
| `a2-mcp-install` | `banbot mcp install/config/doctor`，Claude Code 插件与 skills 包，脚手架预置 `AGENTS.md` 与 MCP 配置，冒烟脚本接入 CI，文档 | 否 |
| `a3-mcp-gateway` | 独立只读网关进程：多节点、令牌鉴权、按节点超时与并发、缓存、Docker 示例 | 否 |
| `a4-live-approval` | 服务端人工审批流、限额与白名单、持久操作 ID 与结果回查，仅 dry_run 验证 | 是，限命令入口 |
| `a5-cli-json-openapi` | 重点查询与预检命令的 `--json`，dev 与 live 只读接口的 OpenAPI | 否 |
| `a6-inspector` | 独立只读巡检进程：规则检测数据缺口、停滞、对账异常，经通知渠道告警，模型只做摘要 | 否 |
| `u1-onboarding` | 首次检查、最小配置表单、数据库与交易所连通性测试、任务续接 | 条件 |
| `u2-task-center` | 统一任务中心（下载、构建、回测、优化），结果到下一步的草稿交接，下载分阶段进度 | 否 |
| `u3-deploy-wizard` | 模拟盘部署向导与受管启动，实盘部署配置与检查单 | 是，限进程管理 |
| `u4-data-advanced` | 数据源能力与 schema、派生诊断、审计报告查看 | 条件 |
| `u5-factor-workbench` | 因子表达式校验、研究运行、标签与组合产物查看 | 条件 |
| `u6-run-diagnostics` | 任务、订单、K 线、日志、审计互相跳转，Hub 证据定位，统一设置与通知测试 | 条件 |
| `u7-search-palette` | 全局搜索与命令面板，双语与窄屏验收 | 否 |
| `u8-agent-settings` | 模型与 MCP 设置页：可用性、可见工具、外发配置、失败原因 | 否 |
| `u9-report-drilldown` | 报告导出、任意 `Values` 叠图、收益统计、基准超额指标 | 否 |

全部完成后由一个集成会话合并、解决冲突、跑性能门禁与全量测试，再合并到 `main`。

**集成状态**

- 已完成：A1–A6、U1–U5、U7–U9 的分支集成与跨任务接线，U6 的运行诊断与设置界面，Go、前端、MCP 和双语浏览器验证。
- 未完成：U6 的通知测试投递、性能门禁的稳定通过。采样与复测见 [第二轮集成报告](result-integrate2.md#性能门禁)。
- 未完成：合并至 `main`，本轮交付分支为 `codex/integrate2`。
