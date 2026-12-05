# A5 CLI JSON 与只读 OpenAPI

分支 `codex/a5-cli-json-openapi`，起点 `002cc8a`。

## 完成项

- 12 个查询和预检命令支持显式 `--json`。统一使用整数 `version: 1`、`data` 或 `error`、单对象 stdout 和独立 stderr。退出码 0 为成功，1 为确定性比较不相等，2 为查询失败。保留 `series list`、`compare-backtests`、表达式预检和 `--version` 的原有默认格式。
- 版本和环境命令查询构建信息与目录状态。配置预检复用现有静态校验。品种与范围命令查询已持久化的 SID 和覆盖元数据。任务状态读取 `banpub.db`，回测摘要读取既有时序和统一回测产物。输出通过白名单省略配置原文、任务执行参数、诊断原文和环境变量值。
- 开发端 `GET /api/dev/openapi.json` 发布策略目录和时序覆盖查询，使用开发端现有 Basic Auth 策略。实盘 `GET /api/bot/openapi.json` 发布版本和账户风险摘要，获取文档须通过 JWT、用户 IP 规则和账户授权。两份 OpenAPI 3.0.3 文档的 `info.version` 均从 `1.0.0` 起独立演进。
- 命令参数、版本与鉴权见 [项目文档](../project/08_entry_opt_web_rpc.md)。用户用法同步到中英文站点。

## 命令盘点

盘点覆盖 Cobra 内置根命令、命令组及其公开别名和内部入口。下表按规范名称列出。

| 入口 | 采用 JSON v1 | 其余命令 |
| --- | --- | --- |
| 根命令 | `version`、`validate`、`explain` | `--version` 和帮助、默认及显式 `web`、`mcp`、`hub`（`spider`）、`trade`、`backtest`、`research`、`optimize`、`bt-opt`、`init`、`internal inspect-data-plan` |
| `kline` | `ranges` | `down`、`repair-ranges`、`load`、`agg`、`export`、`purge`、`correct`、`verify`、`adj-calc`、`adj-export` |
| `series` | `list` | `down` |
| `tool` | `compare-backtests`、`backtest-summary`、`doctor`、`task-status`、`validate-config`、`symbols`、`list-strats` | `collect-opt`、`sim-bt`、`test-pickers`、`load-cal`、`data-server`、`calc-perfs`、`corr`、`merge-assets`、`data-audit refresh-review/funding`、`cmp-orders`、`bt-factor`、`bt-result`、`test-live-bars` |
| `data`、`tick`、`live` |  | `data export/import/archive`、`tick convert/to-kline`、`live down-order/close-order` |

`kline verify`、审计、离线比对与报告加工工具继续沿用各自的工作流。发布接口限定在四个现有 GET 操作。

## 改动文件

| 范围 | 文件 |
| --- | --- |
| Cobra 接入与兼容 | `entry/{common,main,series,backtest_compare,factor_expression_commands}.go` |
| 查询与进程测试 | `entry/{json_query,json_query_test,query_commands,query_market,query_report}.go` |
| HTTP 接入、描述与契约测试 | `web/{dev,live}/{main,openapi,openapi_test}.go`、`web/openapi/document.go` |
| 文档 | `doc/project/{README,08_entry_opt_web_rpc}.md`、`bandoc/{zh-CN,en-US}/{guide/bot_usage,api/web}.md`、本文 |

## 验证

| 检查 | 结果 |
| --- | --- |
| `TMPDIR=/private/tmp go build ./...` | 通过。 |
| `TMPDIR=/private/tmp go test ./entry ./web/... ./scripts -count=1 -timeout=120s` | 通过。包括旧格式、JSON 退出码与流分离、敏感字段、路径穿越、命令注入、只读路由与认证、实盘跨账户拒绝。 |
| `TMPDIR=/private/tmp go vet ./entry ./web/...` | 通过。 |
| 临时 PostgreSQL 实例与 SELECT 角色 | 通过 5 项检查。验证 SID 游标、市场过滤、参数化筛选、覆盖区间分页和空结果。 |
| `web/ui` 的 `npm run build` 和 `npm run check` | 通过。类型检查 0 错误、28 条现有警告。 |
| Node 测试 | 64 项通过。56 项原生 MJS 测试，8 项按 Vite 的 K 线模块入口打包执行的 TypeScript 测试。 |
| `git diff --check` | 通过。 |

## 性能与验证边界

- CLI 的命令识别在进程启动时执行一次。编码只发生在明确调用查询命令时。任务、行情与回测摘要通过独立连接或文件读取已持久化的数据，无逐 bar/tick 调用。
- OpenAPI 在 Web 服务器注册路由时构造文档，HTTP 请求只经现有鉴权并序列化描述。被描述的读接口沿用现有处理器，无新增撮合、下单、审计刷盘或策略回调工作。
- 改动限于 `entry/` 查询入口、`web/` 与文档，按任务规则免跑 `scripts/perf/compare.py`。回测产物的写入、计算和投影未修改，既有确定性回归通过。此次未重跑 `d3fda2b` 的产物逐字节对照或性能门禁。
- 配置预检仅覆盖静态检查。数据库查询在 PostgreSQL 上做了成功路径冒烟，未连接实际 QuestDB 实例。开发端 OpenAPI 的时序覆盖响应 schema 用现有 Go 模型验证，HTTP 测试覆盖鉴权和参数校验。实盘通过隔离的 HTTP 运行态测试验证，无真实账户联调。
- 品种和范围命令在已有 ORM 读取后分页。大目录或大量覆盖片段的读开销取决于已有查询结果集。非标准端口通过 `database.db_type` 明确选择后端。
