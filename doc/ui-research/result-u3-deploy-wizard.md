# U3 模拟盘部署向导

## 完成项

- 开发端 `/trade` 接受当前编译的时序策略、完成回测和成功优化试验，生成绑定单个模拟账户的脱敏 `dry_run` 配置。预检查验二进制、配置、端口、数据库、市场元数据、Hub 模拟账户和行情样本。
- 受管启动复用 `trade --no-default`，以预览 ID 去重。运行页显示 ID、子进程状态、脱敏诊断、退出码、停机 journal 及 dash 登录链接。停止发送 SIGTERM。浏览器刷新后可以继续观察，开发服务重启后可以按 ID 读已记录的结果。
- 实盘审阅另选账户和环境，展示配置差异、配置缺项、权限及审计检查单。实盘阶段只读。
- 部署 API 使用开发 Web 的 Basic Auth，要求回环连接和同源请求。模拟子进程只接收一个没有交易所凭据的账户。dash 只监听回环，启用只读角色。通用编辑器拒绝访问私有部署目录，包括已存在的符号链接别名。

## 改动文件

| 位置 | 内容 |
| --- | --- |
| `web/dev/deploy_{api,config,review}.go`、`deploy_api_test.go` | 部署 API、工作区与研究配置组装、预检与实盘审阅、鉴权和安全测试 |
| `web/dev/deploy_process*.go` | 固定参数进程启动、文件租约、SIGTERM、状态与退出恢复、日志白名单、dash 探测、进程测试 |
| `web/dev/{main,runtime,api_dev}.go`、`entry/{runtime_web,ui_deploy}.go` | 开发服务接线、私有目录约束和已有运行校验的只读复用 |
| `web/ui/src/routes/(dev)/trade/`、`web/ui/messages/{en-US,zh-CN}.json` | 双语向导、运行观察、实盘差异和前端测试 |
| `doc/project/08_entry_opt_web_rpc.md`、`bandoc/{zh-CN,en-US}/guide/live_trading.md` | 项目和用户文档 |

## 验证

- `go build ./...`、`TMPDIR=/private/tmp go test ./web/dev ./entry ./web/live`。
- `TMPDIR=/private/tmp go test -race ./web/dev -run '^TestDeploy'` 和 `go vet ./web/dev ./entry`。
- `npm run build`、`npm run check`、`node --test 'src/routes/(dev)/trade/deploy.test.mjs'`。类型检查 0 错误，28 条告警均在未改动文件。4 个 Node 测试通过。
- Chrome 用模拟响应验证 390 px 与 1440 px 下的预检、启动、状态、停机和审阅界面，无横向溢出。
- Go 测试覆盖真实回环 HTTP 鉴权、账户越权、路径穿越、命令参数注入、配置及日志脱敏，使用测试子进程覆盖启动、仪表盘探测、并发启动拒绝、退出、SIGTERM 及重启后的观察。现有 `entry` 测试同时覆盖普通命令入口和因子历史 `trade --dry-run`。

## 性能

- 开发 API 仅在请求时读取研究产物，探测数据库及选定模拟 Hub 账户。文件写入、日志筛选与 dash 探测由开发服务的进程管理承担。
- `entry` 仅在创建开发 Web 时装配预检回调。受管启动使用现有 `trade` 路径，受管停止使用现有信号和 journal。
- Svelte 页面、语言文件和文档不参与机器人及回测运行。逐 bar/tick、订单处理、撮合、回测与优化运行代码无改动。未调用性能门禁脚本。

## 边界与待验证

- 受管启动面向已注册的线性合约时序模拟账户、同机开发 Web 和 Hub。因子与混合策略、远程受管节点和受管实盘启动留在本轮范围之外。
- 回测及优化试验复用已保存的配置和参数，以当前已编译的策略二进制运行。历史二进制的精确复现无法从现有产物保证。
- 行情预检使用已加载的市场元数据及 Hub 单个报价样本。完整订阅与预热由子进程完成。本轮通过模拟 API 与受控子进程验证，未在接真实公共行情的隔离 Hub 上完成浏览器到机器人全链路验收。
- 开发服务异常退出后可以观察启动记录和可用的 journal，子进程状态可能未知。新服务不接管进程或按 PID 发信号。受管停止仅结束机器人，账户内已有挂单和保护仍由 Hub 持有。
