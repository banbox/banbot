# a2-mcp-install 交付报告

基于 `002cc8a`，交付于 `codex/a2-mcp-install`。

## 完成项与改动文件

| 范围 | 交付 |
| --- | --- |
| `entry/mcp*.go`、`entry/runtime_web.go`、`web/dev/common.go`、`web/mcp/allow_tools.go` | 四种客户端的 stdio 配置生成、默认安装预览、显式应用、私有备份和卸载。生成配置限定为本机研究，默认在服务端按白名单提供只读工具，可显式启用研究任务。诊断检查项目和数据路径、握手、工具权限与已编入策略，可指定策略名。 |
| `web/dev/{strat,api_dev,main_test,strat_test}.go`、`web/ui/src/routes/(dev)/strategy/+page.svelte`、`web/ui/messages/{zh-CN,en-US}.json` | `mcp scaffold` 与开发 Web 新建策略表单共用生成器。可选补齐 `AGENTS.md`、只读 `.mcp.json.example` 和验证命令。原有文件保留。绑定的项目根目录限制源码和脚手架写入。 |
| `packaging/mcp/` | Claude Code 插件与独立 skills 包。生成器从 `kb/skills/` 的嵌入式工作流与插件版本生成两套 `SKILL.md`，可离线检测漂移。 |
| `scripts/mcp-smoke/`、`.github/workflows/mcp-smoke.yml` | Claude Code、Codex、Cursor 的只读与研究运行配置共六组冒烟，外加 `doctor`。研究运行覆盖提交、轮询至运行中、取消和终态复查。CI 的运行步骤在 Linux 网络命名空间内执行，依赖下载和编译在此步骤之前。保留既有 HTTP 模式及缺条件时的 `SKIP`。 |
| `doc/project/08_entry_opt_web_rpc.md`、`bandoc/{en-US,zh-CN}/{advanced/mcp,guide/init_project}.md` | 项目文档和双语接入、初始化指南同步。 |

## 测试结果

- `TMPDIR=/private/tmp go build ./...`、`go test ./entry ./web/dev ./web/mcp ./kb ./packaging/mcp ./scripts/mcp-smoke` 及同范围 `go vet` 通过。覆盖重复安装、卸载、备份、保留其它设置、拒绝未管理条目和路径逃逸、字面参数与凭据隔离、真实 stdio 命令的只读发现/调用权限，以及 Web 脚手架的鉴权、向后兼容和路径/代码注入校验。
- `mcp-smoke --clients --bin <本机构建的 Banbot>` 七项通过。缺二进制的客户端模式和缺 fixture 的 HTTP 模式正确退出并输出 `SKIP`。冒烟复用实际开发工具、调度器和 SQLite，回测子进程由 fixture 保持运行至取消。
- `go run ./packaging/mcp -check` 和 Claude Code 2.1.337 的 `claude plugin validate packaging/mcp/claude-plugin --strict` 通过。插件目录校验有未提供目录图标的提示。
- `npm run build` 与 `npm run check` 通过，类型检查 0 错误、14 条警告。Node 导航、双语目录、序列值和 `src` 下的 `.test.mjs` 共 59 项通过。390 px 浏览器检查确认中英文选项可见且可切换，表单鉴权和生成结果由 Go 测试覆盖。
- 额外运行的既有 `scripts/timezone.test.ts` 在裸 Node 下无法解析无扩展名导入。临时解析适配后 4 项通过，图表测试因当前共享依赖的 `klinecharts` 未提供测试所用的 `FormatDateType.XAxis` 失败。该测试及其依赖未改动。

## 性能

- 安装、配置打印、诊断和脚手架只在各新 CLI 命令或创建策略表单执行。客户端配置文件备份只发生在显式应用时。
- `entry/runtime_web.go` 仅在构造 Web/MCP 服务时选择策略项目路径。工具筛选在 stdio 启动时运行一次。研究运行调用原有任务服务，未向逐 bar/tick、撮合、订单或回测热循环添加工作。
- 包装、文档和冒烟只参与分发、检查及测试。按本任务的范围规则未运行性能门禁。未改动策略引擎、订单生命周期、存储模型或回测计算路径，未测量与 `d3fda2b` 的产物或性能差异。

## 未验证与限制

- 冒烟使用 Go MCP SDK 加载实际生成的配置，未启动各客户端桌面应用。未运行 GitHub 托管 runner，也未以真实回放数据库运行 HTTP fixture。Claude Desktop 自动安装路径仅适用于 macOS 和 Windows，Windows 实机未验证。
- 安装遇到名称冲突、未识别的配置结构或无法安全合并的 Codex TOML 时退出，保留原文件。客户端配置含本机绝对路径。备份是原客户端配置，可能含用户此前自行写入的值，文件按私有权限创建。
- 兼容既有手动 stdio 入口。生成的只读模式限制 MCP 工具，开发服务启动仍使用研究数据库配置。以项目与数据目录隔离研究工作；本任务未新增网络端点或实盘写入能力。
