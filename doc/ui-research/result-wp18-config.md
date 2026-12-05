# WP18 配置在线修改

## 完成项

- 设置页保留原有浏览器时区、账户入场暂停与恢复、脱敏 YAML 视图。管理员可编辑机器人展示时区及通知语言，预览服务端返回的字段差异后确认保存。页面区分运行值和保存值，并显示重启所需的最后一项 `-config @ui-config-*.yml` 参数。
- 写接口要求 JWT 用户具备当前可交易账户的 `admin` 角色。预览绑定用户、账户及覆盖文件版本，10 分钟内有效。确认必填幂等键，重放返回已有结果，复用键确认不同预览或覆盖文件被并发修改时返回 409。
- 仅将白名单值和审计注释写入机器人与账户专属的 YAML 覆盖文件。两者原子替换，提交前的失败保留原文件和审计。若共享写入器在替换后报告目录同步错误，接口以重新读取的完整文件判定提交结果。覆盖文件内的审计记录持久化操作者、账户、时间、修改字段和幂等键哈希，键的原值及启动配置凭据不进入记录。

## B3 逐键核实

proposal §4.3、§6 与 §7 没有列出具体 YAML 键。依据其中的入场开关和 Lean 通知、重启场景，从现有配置与消费代码核实以下候选。

| 键或操作 | 源码与生效路径 | 表单 |
| --- | --- | --- |
| `set_entry_pause` | `web/live/ops_api.go` → `biz/remote_command_job.go` → 运行时账户入场检查。是账户动作，暂无对应 YAML 键。 | 保留现有即时暂停、恢复。 |
| `display_timezone` | `config/run_spec.go` 在加载时解析，`entry/runtime_logger.go` 和机器人运行时持有已解析的位置，`web/live/biz.go` 的 `displayLocation` 读取运行时快照。CLI `-tz` 优先。 | 需重启，可修改。 |
| `show_lang_code` | `config/runtime_config.go` 缺省为 `zh-CN`。通知初始化时由 `biz/telegram_order_manager.go` 建立 `rpc.Session`，`rpc/session.go` 和 `rpc/telegram_runtime.go` 持有配置快照并按该语言加载资源。 | 需重启，可修改为 `zh-CN` 或 `en-US`。 |
| `rpc_channels.<name>.disable`、`msg_types`、`accounts`、`keywords`、`retry_delay`、`min_intv_secs` | `rpc/session.go` 和 `rpc/notify.go` 构造通知会话与通道，通道读取初始化设置。渠道启停还可能影响 Telegram 命令入口，覆盖块可能包含凭据。 | 只读。 |
| `accounts.<account>.rpc_channels` | `rpc/notify.go` 启动时把账户覆盖合并到命名通道。写入该块需要原始来源和账户范围。 | 只读。 |
| `mail.enable`、`mail.host`、`mail.port`、`mail.username`、`mail.password` | `rpc/session.go` 使用会话配置创建邮件发送器。邮件启停属于通知连接配置，该块包含凭据。 | 只读，敏感整块从现有视图省略。 |
| `webhook.<type>.content` | `rpc/session.go` 从会话持有的配置读取模板。模板及动态渠道参数的完整合法值边界未核实。 | 只读。 |
| `ntp_lang_code` | `runtime/runtime.go` 初始化调度器及 NTP 设置，`exg/biz.go` 另有旧入口。该字段涉及运行时计时。 | 只读。 |
| `api_server.verbosity` | `doc/config.yml` 将它标为保留字段。现有 Web 服务未确认有生效路径。 | 只读。 |
| 自动重启 | Lean 参考中有部署选项，Banbot 未核实有对应的实盘 YAML 键。 | 无表单。 |

## 改动文件

- `web/live/config_edit.go`、`web/live/config_edit_test.go`，以及 `web/live/biz.go` 的一行路由注册。
- `web/ui/src/routes/dash/setting/` 下的 `+page.svelte`、`ConfigEdit.svelte`、`config-edit.ts` 和 Node 测试。中英文消息文件追加对应文案。
- `doc/project/08_entry_opt_web_rpc.md` 的实盘 API 和配置页说明。

## 验证

- `TMPDIR=/private/tmp go test ./web/live ./config -count=1 -timeout=120s` 通过。WP18 用例覆盖 JWT、角色和账户隔离、脱敏、预览无写、过期与并发版本冲突、落盘审计与重放、失败保留原文件，以及用同一启动加载器读取覆盖文件。
- `go build ./...` 最新复跑阻塞在包外的 `web/dev/mcp_tools.go:222`，该处引用了未定义的 `ctx`。
- `node --test src/routes/dash/setting/config-edit.test.mjs` 通过，共三项。
- 在共享源码的隔离副本运行 `npm run build`。最新复跑通过前端编译，静态预渲染在包外的 `(dev)/backtest/item/+page.svelte:62` 读取 `url.searchParams` 时失败。
- 隔离 Vite 开发服务中 `/en-US/dash/setting/` 返回 200。Chrome 模拟确认预览前零写入，首次确认失败可用同一个幂等键重试，成功后显示已保存状态和重启参数。

## 偏离与待完成

- Web 运行时快照没有启动配置源链。采用显式加载的重启覆盖，现有 YAML 文件和运行中快照保留。若要自动定位并写回实际启动源文件，需由启动装配层提供受信任的来源与优先级。自动重启未接入。
- proposal 建议复用 `RemoteCommandService`。当前包范围内用覆盖文件与审计的同一次原子提交实现，审计可从文件读取。`/dash/audit` 仍查询远程交易命令。未使用真实机器人重启联调。
