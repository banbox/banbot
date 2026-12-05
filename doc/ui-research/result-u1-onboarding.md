# u1-onboarding 实施报告

## 完成项

- 开发首页检查数据目录、数据库连通性、配置市场的本地 K 线覆盖、二进制已注册策略和空间内最近回测。工作区未就绪时仍可打开设置，修正后重启开发服务即可启用研究路由。
- 设置表单覆盖数据库、交易所和市场、账户、时区、计价币和回测默认值。表单显示配置来源、保存值、运行值和生效时机，并按字段报告验证或连通性错误。数据库测试只做限时 PGWire 连接和 Ping，交易所测试使用 banexg 公共行情接口。测试使用当前草稿，无需先保存。
- 首次回测表单可选择已编译时序策略和交易对，配置周期与模拟起始余额。写入已有策略配置时继续使用高级编辑器。行情缺口、下载和回测提交通过已有页面和 API 完成。
- 表单原子更新本地覆盖中提交的字段，保留未知键、扩展字段和 YAML 标量类型。高级 YAML 用摘要处理并发修改，凭据显示为环境变量引用或掩码。新账户默认 `no_trade: true`，账户密钥编辑作用于指定账户及所选交易所的生产配置。
- 首页可续接近期查看的下载或回测。浏览器仅存储任务类型、任务 ID 和工作区标识，恢复前重新验证目标。缺少可用记录时可回到最近一次回测。

## 改动文件

| 提交 | 文件与范围 |
| --- | --- |
| `9d1d940` | `entry/runtime_web{,_test}.go`；`web/dev/{api_dev,main,runtime}.go`、`service_onboarding{,_test}.go`、`service_setup_{config,example,probe,test,yaml}.go`；`doc/project/08_entry_opt_web_rpc.md` |
| `f0fd676` | 开发端首页、布局、设置路由；`web/ui/src/lib/dev/{SetupForm,SetupYaml}.svelte`、`{onboarding,setup}.ts` 及同名 Node 测试、`web/ui/src/lib/netio.ts`；中英文 messages 和 `bandoc/{en-US,zh-CN}/guide/quick_local.md` |

## 验证

- `TMPDIR=/private/tmp go build ./...` 和 `TMPDIR=/private/tmp go test ./web/dev ./entry ./config` 通过。新增测试覆盖空目录启动、数据库失联、鉴权和工作区隔离、草稿 Ping 修正后重试、路径穿越和符号链接、命令形式字段拒绝、凭据掩码往返、并发摘要和首个回测配置归一化。另用临时 PostgreSQL 实例验证了保存的数据库引用和有无行情覆盖的状态。
- `npm run build` 与 `npm run check` 通过，类型检查 0 个错误，已有图表及树组件告警仍在。工作树的新增本地导入使用相对路径，避免共享依赖目录导致类型检查读取主仓库里的模块。
- `node --test web/ui/src/lib/dev/onboarding.test.mjs web/ui/src/lib/dev/setup.test.mjs` 通过 10 项。Chrome 在 390 × 844 px 验证中英文首页、设置与高级 YAML 可用，无横向溢出。浏览器以测试响应覆盖续接、跨工作区回退、权限和空状态。另从隔离空目录启动 Go Web 和构建后的静态页面，验证真实的设置模式响应。
- `git diff --check` 通过。

## 性能

- `entry` 只在开发 Web 入口构造运行时失败时选择设置模式。
- `web/dev` 的状态读取、配置文件原子写入及限时网络探测只在 HTTP 请求中执行。仅设置模式跳过研究调度、图表服务及 MCP。
- `web/ui` 的表单和续接只在浏览器中执行，下载及回测继续调用原有入口。
- 本任务未触达逐 bar/tick、撮合、下单、回测计算或存储模型。按分工未运行性能对照，也未对 5% 阈值或基线产物一致性作实测结论。

## 限制

- 真实交易所行情下载到首个回测完成的端到端链路未实测。当前证据覆盖数据库、页面和任务交接、草稿生成及现有测试。
- 仅设置模式须重启进程。数据库探测支持 PostgreSQL 风格 URL 和 `sslmode`、`connect_timeout` 参数。公共行情测试依赖适配器支持公共 ticker，无法验证私有账户权限。
- 高级 YAML 预览省略注释。语法损坏或含锚点、别名、合并键的文档需在主机侧编辑。掩码保留原位置的值，覆盖不应与含掩码的序列重排同时进行。新增脱敏覆盖本次设置接口，旧版研究快照和通用文件读取保留既有契约。
- 本次未发布 UI 静态包或更改版本，隔离预览使用本分支构建的产物。依赖库无改动。
