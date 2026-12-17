---
title: "web 包与子包"
---

web 是 HTTP 装配入口，不拥有另一套策略引擎或账户模型。开发回测和实时监控使用不同 typed dependencies 与生命周期。

本页属于宿主/引擎 API，不在[策略稳定 import 集合](../guide/strat_custom.md#sdk_imports)内，签名可能随版本调整；策略代码只依赖稳定集合。

## 开发界面

`web.NewDevCommandWithFactory(factory DevServerFactory)` 将 entry 提供的 server factory 注入命令；`web.NewCommand(factories...)` 与 `web.RunDev(args, factories...)` 是对应的命令与执行入口。`DevServerFactory` 即 `web/dev.ServerFactory`：`func(*dev.CmdArgs) (*dev.DevServer, func(), error)`，由 entry 创建 Runtime 与会话并返回 cleanup。`dev.NewDevServer(dev.DevDeps)` 接收 `Data *data.RuntimeDeps`、配置路径、数据维护执行器和回测预检函数。临时数据工具任务使用自己的状态，外部依赖按借用合同释放。

开发 API 调用同一 entry 回测预检和执行工厂，统一配置、字段来源和 TS/CS/mixed 路由不在 Web 重建。配置加载只读，显式编辑保存使用冲突检查和原子写；读取旧 YAML 不自动迁移生产数据。

开发端导航的 **任务中心** 汇集本工作区的下载、归档导入、构建、回测与优化。按类型和状态筛选，打开任务可查看输入、进度、失败说明、日志及可用产物，也可复制任务链接，稍后在同一工作区重开。只有支持取消的任务显示取消按钮。下载和导入显示阶段及可用的写入行数，已写入的数据可能在取消后保留。

在数据区段上可新建回测草稿，在优化试验上可用该试验的策略参数和训练区间新建回测草稿。时序回测报告可用已有配置和研究区间创建优化草稿。检查草稿后再提交运行。

## 实时监控

`web.StartApi(lifecycle live.ServerLifecycle, deps *biz.RuntimeDeps) (*ApiServer, *errs.Error)` 与 web/live 的同名函数绑定当前任务。HTTP、认证、WebSocket、订单/钱包查询都使用实例状态；生命周期 owner 在取消时 Stop，然后 Join 等待 handler/writer。

监控发送对慢 WebSocket 客户端有界，不阻塞交易 callback；停止时不再接纳新 handler，等待已接纳工作后清理。`live.RegisterBotAPI(router, deps)` 把一个任务的账户路由不带鉴权地挂到 router 上，访问控制由调用方负责。

实盘 API 的请求/响应结构定义在 web/live 的各 handler 内，不是导出的 Go 类型。web/live 导出的入口是 `StartApi`、`RegisterBotAPI`、`RegisterGatewayReadAPI`、`RegisterGatewayLink` 和 `CreateAuthToken`；具体路由和验证以该服务器实际注册为准。

见[entry](entry.md)、[runtime](runtime.md)、[实盘](../guide/live_trading.md)。

## 品种与市场标识

HTTP、WebSocket 与 MCP 载荷用同一组字段标识品种（`web/base.SymbolView`）：

| 字段 | 含义 |
| --- | --- |
| `sid` | 品种 id |
| `symbol` | 规范代码 |
| `scope` | 品种的上市范围 |
| `asset`、`kind` | 资产类别和品种类型（`spot`、`perp`、`future`、`option` 等） |
| `market` | 品种所属的任务市场的标签（配置 `markets` 下的键）；不属于任何市场时为空 |
| `venue` | 读取该品种所经的行情场所 id |
| `combined`、`list_ms`、`delist_ms`、`agg_rules` | 是否合成品种、上市/退市时间（毫秒）、聚合规则 |

请求用 `base.InstrumentRef{sid, market, symbol}` 选择品种，由 `base.ResolveInstrument(catalog, ref)` 解析：`sid > 0` 时按 sid 取，忽略其余字段；否则给出 `market`（市场标签）时在该市场内按 `symbol` 查找，未给出时按标签顺序在任务的各市场中查找。既无 `sid` 也无 `symbol`、未知的市场标签或未知代码返回错误。

K 线路由组 `/api/kline`（开发端与实盘相同）：`GET /symbols`（可选 `market` 标签，结果按市场标签和代码排序）、`GET /hist` 与 `GET /order_excursion`（`sid`，或 `symbol` 加可选的 `market`）、`GET /series`、`GET /data_sources`、`GET /all_inds`、`POST /calc_ind`。`/api/ws` 的 subscribe/unsubscribe 消息同样使用 `sid`，或 `symbol` 加可选的 `market`。实盘登录响应和统计信息用 `markets` 数组描述任务的市场，元素为 `core.MarketRef`：`label`、`profile`、`data_venue`、`trade_venue`、`type`。只针对一个市场的请求在多市场任务上未指明市场时返回 400。

## OpenAPI 与错误格式

- `GET /api/dev/openapi.json` 描述开发端已发布的接口（品种与数据读取、策略目录、时序覆盖、命令面板、脚本只读、连接令牌等）。开发端配置 `--password` 时，使用用户名 `banbot` 的 Basic Auth。无密码访问要求回环监听，并使用 `localhost` 或 `127.0.0.1` 等回环地址访问。
- `GET /api/bot/openapi.json` 描述实盘已发布的接口（版本、账户风险摘要、命令面板、脚本只读、K 线与序列读取、连接令牌等）。获取文档需提供 `X-Authorization: Bearer <JWT>` 和获授权的 `X-Account`，并满足用户 IP 规则和机器人的账户绑定。账户相关接口在文档中声明必填的 `X-Account` 请求头，版本只校验 JWT 和 IP。

两个文档均为 OpenAPI 3.1.0，由服务实际挂载的接口生成，`info.version` 独立于 BanBot 版本。

所有 HTTP 接口的错误响应均为 JSON：`{"error":{"code":"invalid_argument","field":"timeframe","message":"..."}}`。`code` 取值 `invalid_argument`（400）、`unauthorized`（401）、`forbidden`（403）、`not_found`（404）、`conflict`（409）、`rate_limited`（429，带 `Retry-After`）、`unavailable`（503）、`internal`（500）；`field` 在能定位到具体入参时给出。MCP 工具返回同一组 `code`，并带 `stage` 与 `reason` 字段。

## 访问与认证

- 开发 WebUI：`bot web --host 127.0.0.1 --port 8000`；绑定 `0.0.0.0` 或 `::` 必须传 `--password`，Basic Auth 用户名为 `banbot`。界面包含策略文件编辑与构建能力。
- 实盘 Dashboard：由 `api_server` 启用，登录和账户角色通过 `users` 配置；`enable: true` 时必须设置非空 `api_server.jwt_secret_key`（JWT 签名密钥，请勿泄露），否则拒绝启动。它与开发 WebUI 的 Basic Auth 相互独立。登录自带防暴力破解：按 IP 与用户名统计失败，默认 5 次后锁定 30 秒并指数退避（上限 1 小时），锁定期间密码正确也返回 429 和 `Retry-After`；`api_server.pow_captcha` 可启用内置工作量证明验证码（见下），`api_server.turnstile` 可启用 Cloudflare Turnstile 验证码，二者互斥（`GET /api/auth_options` 返回是否启用与 site_key，登录体附带 `turnstile_token`，Cloudflare 不可达时拒绝登录）；部署在反向代理后须配置 `api_server.trusted_proxy_header`，否则所有用户共享代理 IP 的计数。`jwt_secret_key` 建议至少 32 位随机串，短于 32 位会警告。
- 实盘 `/api/kline`、`/api/kline/csv/upload`、`/api/ws` 默认要求 JWT；WebSocket 握手可用 `Sec-WebSocket-Protocol` 中的 `bearer.<JWT>` 携带令牌。`api_server.allow_unauthenticated_chart_api: true` 时这三组路由不鉴权，远程部署应保持默认值，或通过反向代理认证。

#### 登录验证码：内置工作量证明（PoW）

`api_server.pow_captcha.enable: true` 启用，无需注册任何服务、不依赖外部网络，是实盘 Dashboard 导出包的默认方案；与 `turnstile` 互斥（同时启用拒绝启动）。

- 它**不能证明访问者是真人**：每次登录尝试前，客户端要先花一小段 CPU 时间做哈希碰撞，攻击者每猜一次密码都有算力成本。只能提高暴力破解成本，不能阻止有算力的定向攻击；请与登录锁定、强访问密钥和 HTTPS 一起使用。明文 HTTP 下传输的密码可被窃听，请把 Dashboard 放在 HTTPS 反向代理之后。
- 配置：`max_number`（默认 300000，范围 1000~5000000）、`ttl_seconds`（默认 120，范围 30~600）、`challenge_per_minute`（每 IP 每分钟领题数，默认 30）。
- `GET /api/auth_options` 返回 `{"captcha":"none|pow|turnstile","turnstile":{"enabled":false,"site_key":""},"pow":{"enabled":true,"max_number":300000}}`。
- `GET /api/captcha_challenge`（公开、`Cache-Control: no-store`）返回 `{"algorithm":"SHA-256","challenge":"<hex sha256(salt+number)>","maxnumber":300000,"salt":"<32位hex>?expires=<unix秒>&","signature":"<hex hmac-sha256(secretKey, challenge)>"}`。服务端随机取 `number∈[0,maxnumber]`，不返回；服务端不保存已颁发的题目。按 IP 每分钟限 `challenge_per_minute` 次，超过返回 429 与 `Retry-After`，并计入全站登录限速。
- 客户端从 0 到 `maxnumber` 找到使 `hex(sha256(salt + 十进制字符串(n))) == challenge` 的 `n`，登录体附带 `pow_token` = 标准 base64（含填充）(JSON `{"algorithm":"SHA-256","challenge":...,"number":n,"salt":...,"signature":...}`)，长度不超过 2048 字节。
- 校验（先于密码比对）：算法必须为 `SHA-256`；用 `secretKey = HMAC-SHA256(jwt_secret_key, "banbot-pow-captcha")` 重算 `signature` 并常量时间比较；`salt` 中的 `expires` 缺失或已过期则拒绝；重算哈希与 `challenge` 常量时间比较；`number` 须在 `[0, 5000000]`；同一 `signature` 只能使用一次（进程内上限 20000 项的防重放集合，满时先清过期项，再淘汰最旧项）。
- 错误：未带 `pow_token` 返回 403，错误信封的 `message` 为 `captcha_required: pow_token is required`；校验失败（签名错、过期、number 不对、重放）403，`message` 为 `captcha_failed: captcha verification failed`。验证码失败不计入密码失败次数，但计入全站限速。
- 自适应加难：颁发题目时，对近期（`login_guard.window_seconds` 内）有失败记录的 IP，`maxnumber` 乘以 `2^n`（上限 8 倍，不超过 5000000），其中 `n = min(3, 该 IP 已触发的锁定次数 + 窗口内失败数 // ceil(max_failures/2))`；默认配置下 3 次失败 2 倍，锁定一次后 2 倍，之后逐级到 4、8 倍；窗口内无新失败或登录成功后恢复。正常用户不受影响。

普通用户通过[快速开始](../guide/quick_local.md)和[实时交易](../guide/live_trading.md)配置服务。开发 API 的回测任务启动子进程，当前任务参数按空格拆分，相关输入/输出路径应避免空格。
