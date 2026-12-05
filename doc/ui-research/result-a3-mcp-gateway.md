# A3 独立只读 MCP 网关

基于 `002cc8a`，交付于 `codex/a3-mcp-gateway`。

## 完成项

- `banbot mcp gateway --config …` 以独立进程提供无会话的 Streamable HTTP `POST /api/mcp`。客户端短期 bearer 绑定 audience、主体、节点和账户。网关每请求读取摘要清单，拒绝未生效、已过期、错误 audience 和已撤销的令牌。
- 白名单以节点 HTTPS origin 或数字回环 HTTP origin 配置。各节点凭据由环境变量或文件注入，转发使用固定路径，拒绝重定向。启用 `api_server.mcp.gateway_read` 的机器人独立检查节点凭据、原始主体、运行时绑定账户和七个只读工具的白名单。常规实盘 JWT 和 MCP 权限沿用原路径。
- `list_nodes` 展示客户端授权和各节点的配置配额。读取返回节点、账户、来源、取数时间和缓存标记。分页、超时、并发、响应大小及读缓存有界。后端拒绝、过载、超时和不可达可区分，故障只影响对应节点。
- Docker 示例使用非 root、只读容器和单个专用目录挂载。中英文指南覆盖请求认证、节点授权及客户端令牌轮换。

## 改动文件

| 路径 | 改动 |
| --- | --- |
| `entry/mcp.go`、`entry/mcp_gateway.go` | 注册并运行独立 Cobra 子命令。 |
| `web/mcp/gateway/{auth,config,gateway,node,tools}.go`、`gateway_test.go` | 短期令牌、配置验证、MCP 工具、固定路由、按节点隔离和两节点冒烟。 |
| `web/live/{main,biz,service_reads,status_api,mcp_gateway_read,mcp_gateway_read_test}.go` | 节点路由、账户授权、快照读取、字段裁剪及兼容性测试。 |
| `config/{types,biz,snapshot,snapshot_test}.go` | 节点入口的可选配置、独立快照和脱敏回归测试。 |
| `docker/gateway.Dockerfile`、`docker/gateway.compose.yml`、`docker/gateway.example.json`、`docker/gateway.md` | 镜像、部署配置及示例。 |
| `doc/project/{README,01_foundation,08_entry_opt_web_rpc}.md`、`bandoc/{en-US,zh-CN}/advanced/mcp.md` | 接口、部署和维护文档。 |

## 验证

- `TMPDIR=/private/tmp go build ./...` 通过。
- `TMPDIR=/private/tmp go test ./config ./entry ./web/live ./web/mcp ./web/mcp/gateway ./scripts -count=1` 通过。双节点测试以两个 `live.RegisterBotAPI` 夹具和实际节点只读路由运行，覆盖跨账户拒绝、缓存隔离、并发上限、慢节点超时、节点断开与网关重启。另测分页游标、路径穿越和命令注入形式的目标 ID、URL 配置校验及拒绝重定向。
- `TMPDIR=/private/tmp go test -race ./web/mcp/gateway ./web/live -run 'Gateway' -count=1 -timeout=45s` 和 `TMPDIR=/private/tmp go vet ./config ./entry ./web/mcp/... ./web/live` 通过。
- 实际二进制 `mcp gateway --help` 通过。进程启动后未认证请求返回 401，收到 SIGTERM 正常退出。
- `web/ui` 的 `npm run build`、`npm run check` 通过。类型检查为 0 错误、28 条已有警告。`node --test src/lib/agent/stream.test.mjs src/lib/dash/*.test.mjs src/lib/kline/auth.test.mjs` 共 15 项通过。
- `CGO_ENABLED=0` 的 Linux arm64 交叉编译通过。当前机器无 Docker，镜像构建和 Compose 启动待验证。

## 性能与边界

- 新 `entry` 命令只装配 HTTP 进程与节点客户端，网关自身的令牌文件读取、缓存和网络调用均由外部请求触发。
- `web/live` 改动限定在管理 HTTP 路由与只读服务。使用既有钱包、订单和执行账本快照。Hub 读取复用管理 RPC。节点同时最多四次读取，保护节点在网关超时后仍未完成的请求。既有数据库、钱包和订单快照访问在有查询流量时仍会产生资源竞争。
- `config` 改动在配置快照装配和脱敏输出执行。Docker 和文档属于部署层。本次没有触及指定热路径包，按任务规则未运行 `scripts/perf/compare.py`，未实测 5% 上限或单独比对回测产物。
- 节点侧凭据适用于显式绑定单一账户的运行时。七个账户读取工具不包含进程日志、配置、任意时序查询或交易控制。账本余额和风险使用现有快照与本地价格，本地价格缺失时估值可能不可用。网关缓存可以在节点收回授权后保留至其 TTL，客户端令牌撤销在下一请求生效。跨节点实际部署、TLS 代理和持续饱和流量未联调。
- 上游 `banexg`、`banta` 及依赖配置无改动。
