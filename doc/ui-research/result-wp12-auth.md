# WP12 鉴权加固

## 完成项

- 核实旧版 `AccRoles` 仅校验账户归属，WP3 四个动作另有 `admin` 校验。新增 `enforce_legacy_write_roles`，缺省保留旧角色授权行为。启用后，平仓、延迟入场及更新跟踪止损的盈亏重算要求 `trade` 或 `admin`，钱包刷新和发起交易记录下载要求 `operate` 或 `admin`。校验先于写操作执行。
- 实盘 `/api/kline`、CSV 和 `/api/ws/ohlcv` 默认校验 JWT、当前用户及允许 IP。配套仪表盘向选中节点发送凭据，WebSocket 协商固定协议并在 JWT 到期时关闭。`allow_unauthenticated_chart_api` 可显式恢复旧客户端的公开访问，涵盖 CSV 上传。
- 登录和策略回调的密码凭据支持 bcrypt `pwd_hash`，适用于全局用户及账户自动生成用户。旧 `pwd` 保留固定长度摘要的常量时间比较，服务启动时提示迁移。脱敏输出隐藏明文和哈希。
- 开发端回环保留免密码访问，其余绑定需要 `--password`。Basic Auth 对固定长度密码摘要做常量时间比较。

## 改动文件

- 实盘鉴权与路由 `web/live/{auth,market_auth,main,biz}.go`，OHLCV 升级入口 `web/base/api_ws.go`，开发端鉴权 `web/dev/{main,common}.go`。
- 配置与脱敏 `config/{types,biz,run_spec}.go`，`go.mod` 将已有的 `x/crypto` 标记为直接依赖。
- 浏览器凭据传递 `web/ui/src/lib/{netio.ts,stores/site.ts,kline/auth.ts,kline/mydatafeed.ts}`、`web/ui/src/routes/dash/+layout.svelte`。
- 回归测试 `config/run_spec_test.go`、`web/live/{auth_hardening,runtime_api}_test.go`、`web/dev/main_test.go`、`web/ui/src/lib/kline/auth.test.mjs`。
- 配置样例 `doc/config.yml` 和项目文档 `doc/project/{01_foundation,08_entry_opt_web_rpc,README}.md`。

## 验证

- `TMPDIR=/private/tmp go test ./config ./web/base ./web/live ./web/dev ./entry ./runtime -count=1 -timeout=120s` 中，`config`、`web/base` 和 `web/live` 通过。覆盖旧角色、严格角色、账户隔离、明文和哈希登录、IP 校验、图表和 CSV 访问、WebSocket 握手及到期关闭。
- `go build ./...` 与上述命令中的 `web/dev`、`entry`、`runtime` 被同一并行改动阻塞，`web/dev/mcp_tools.go:222` 报 `undefined: ctx`。早期重试也曾遇到 MCP 注册签名和研究报告的编译错误。
- `npm run build` 在独立生成目录通过，首次构建遇到并行订单页的 Svelte 模板编译错误。相关 Node 测试 18 项通过。独立目录的 `npm run check` 报 111 个错误和 29 条警告，包括并行页面所用的生成文案缺失，WP12 修改文件无类型错误。
- `git diff --check` 通过。

## 边界

- 部署需要配套仪表盘资源。还在使用旧版静态资源的环境可在升级窗口使用兼容开关，该开关会开放 CSV 上传。开发端在非回环地址启动需要密码。
- `/api/strat_call` 保留策略自行定义的权限语义。旧写路由分级聚焦六条固定路由。测试使用本地 HTTP 和 WebSocket，尚未连接真实实盘账户联调。
- 未撤销已有功能或性能优化，无需核心改动。
