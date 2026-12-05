# a4-live-approval 验收

## 完成项

- 实盘 MCP 写工具和内置助手只创建有两分钟有效期的审批申请。外部客户端收到预览、审批 ID 和仪表盘地址，内置模型只收到审批引用。审批人是同账户下另一个已登录的管理员，批准或拒绝前须重新输入自己的仪表盘密码。申请人使用只读仪表盘角色，节点启用严格旧写路由权限。
- 审批绑定节点、账户、主体、规范化命令和幂等键，以及当时的订单或任务影响范围。派发前重查规则、状态、数量和金额。批量平仓逐笔核对已审批目标。规则按主体和账户配置品种、策略、动作、单笔和累计名义金额、频率及并发上限。紧急封禁可由配置或数据目录中的固定标记文件启动。
- SQLite 控制面账本记录请求、人工决定、派发和执行回执。高风险写在派发状态和额度持久化成功后才进入 `RemoteCommandService`。中断或结果未知时用同一个操作 ID 查询，部分失败保留计数和逐目标状态。有现成 Hub 回执时，详情返回命令证据。审批服务不会再次派发已认领的操作。
- 仪表盘增加中英文审批页、待审批数和助手深链接。审批页覆盖空列表、加载、错误、登录、权限不足、过期冲突和未知回执状态。

## 改动文件

| 范围 | 文件 |
| --- | --- |
| 命令与配置 | `biz/remote_command{,_approval,_enter,_closeall_test}.go`，`config/{types,snapshot}.go` |
| 审批后端 | `web/live/approval{,_api,_preview,_store,_api_test,_store_test}.go`，`web/live/{agent_api,biz,main,mcp_writes,mcp_tools_test}.go` |
| 浏览器助手 | `web/agent/{agent,agent_test,confirm,http,privacy,privacy_test}.go`，`web/ui/src/lib/agent/{AgentPanel.svelte,api.ts,stream.ts,stream.test.mjs}` |
| 仪表盘 | `web/ui/src/routes/dash/{+layout.svelte,approvals/+page.svelte}`，`web/ui/src/lib/dash/{approval-id,approvals,request-account}.ts`，`web/ui/messages/{en-US,zh-CN}.json`，`web/ui/scripts/navigation.test.mjs`，`web/ui/tsconfig.json` |
| 文档 | `doc/project/{01_foundation,05_biz_orders_live,08_entry_opt_web_rpc,README}.md`，`doc/config.yml`，`doc/help_ui.md`，`web/ui/README.md`，`bandoc/{en-US,zh-CN}/advanced/mcp.md` |

## 验证

- `TMPDIR=/private/tmp go build ./...` 通过。`go test ./web/agent ./web/live ./web/mcp ./web/dev ./biz ./config ./data ./opt ./strat` 和 `go vet ./web/live ./web/agent ./biz ./config` 通过。审批、MCP、助手相关测试通过 `-race`。
- 模拟用例覆盖直接 `confirm: true`、权限与账户和节点隔离、异参和重放、过期、路径和 SQL 注入、预览漂移、预算与并发、紧急封禁、账本写失败以及部分失败回查。账本测试跨连接并发并重新打开同一文件验证去重。
- `npm run build`、`npm run check` 和 `node --test $(rg --files -g '*.test.mjs' scripts src)` 通过。类型检查 0 错误，保留已有的 14 条组件警告。56 项 Node 测试通过。`$lib` 类型映射固定在当前工作树，解决共享 `node_modules` 解析到其它检出目录的问题。
- Chromium 使用隔离的模拟 API 验证仪表盘的批准、拒绝、禁止自审、冲突刷新和助手深链接。最终构建在 390 px 下以中英文验证，无横向溢出。未知结果刷新为部分失败后，仍能查看命令 ID、订单 ID 和本地化的 Hub 回执状态。

## 性能

- 审批库仅在显式启用的 dry_run API 服务内打开。审批、凭据校验、额度事务和回执读取属于控制面。`biz` 改动位于远程命令入口，逐目标回执只存在于审批专用结果。`web/agent`、`web/live` 查询和仪表盘轮询均由外部请求触发。策略回调、逐 bar/tick、撮合和回测循环没有增加审批逻辑或落盘。
- 用仓库 `scripts/perf/compare.py` 比较 `/Volumes/Ti600/qnt/banbot/.worktrees/perf-base` 的 `d3fda2b` 与任务。第一次无订阅实盘耗时 +8.13%，同时超过负载或离散度阈值。第二次全部可比较中位数在 5% 内，无订阅实盘 +0.29%，有订阅实盘 +3.00%，整体因离散度为 `UNSTABLE`。两次时序、因子、模拟盘的订单、权益和统计核心产物逐字节相同，因子事件也相同。
- 额外对照任务起点 `002cc8a`，发现普通远程命令多分配 16 B/op。将逐目标回执移到审批专用结果，恢复普通命令结果结构。旧远程命令测试继续覆盖限频、幂等和审计调用。
- 最终完整对照 7 组相对 `d3fda2b` 的超线项为 `LiveNoSubscriber` +9.53%、`LiveSubscribed` 相对基线无订阅 +10.41% 及因子 CPU +7.79%。时序回测墙钟 -17.47%、CPU -15.51%、分配 -19.31%，因子回测墙钟 -0.31%。三类核心产物逐字节一致。部分时间指标相对 MAD 超过 5%，脚本退出码为 1。
- 用留存二进制做 5 组交错的三方诊断。相对 `002cc8a`，最终候选的无订阅实盘 +0.41%、有订阅实盘 -10.01%、因子 CPU -0.05%。`RemoteDispatch` 为 112.8 对 106.8 ns/op，均为 72 B/op 和 2 allocs/op。`RemoteConfigured` 为 131.9 对 128.8 ns/op，75 对 74 B/op，均为 3 allocs/op。诊断的实盘和因子项没有重现完整门禁中的超线结果。
- 原始对照位于 `/private/tmp/a4-perf.RDGn2i/comparison`、`/private/tmp/a4-perf-final.SQsROV/comparison`、`/private/tmp/a4-perf-release.noTsuP/comparison`。任务起点对照及三方诊断位于 `/private/tmp/a4-control.gxVfiV/comparison` 和 `/private/tmp/a4-perf-focused.3ku7ec3c`。

### 性能未达标项

完整门禁仍有实盘时序和因子 CPU 超线。当次采样离散度超标，三方诊断缺少可重复的实盘和因子退化。审批保持默认关闭，真实账户拦截继续生效。集成环境须在低干扰条件下复跑完整门禁。

## 未完成与风险

- 本任务只在 `dry_run` 和模拟订单管理器上验证。真实账户启用前须另行验收，包括行情变化、订单路由差异、真实风险限额，以及断连或重启后的账户对账。
- 预览名义金额按当时可用的行情、数量或入场请求金额估算。派发回执表示命令提交情况。成交及最终仓位由订单和账户视图确认。
- 结果回查按 ID 读取持久审批和可用的本地 Hub 回执。缺少下游证据时保持 `unknown`，中断的 `dispatching` 继续占用并发额。当前没有自动转为终态或释放中断占位的对账流程。保留账本记录维持持久去重。
- 多客户端和双 SQLite 连接已验证。独立网关、真实交易网络及真实模型联调未进入本任务验收。未修改依赖库。
