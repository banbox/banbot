---
title: "MCP 研究工具"
---

在策略项目目录中使用包含该项目策略的 Banbot 可执行文件。MCP 与开发 Web 使用同一份数据目录和数据库配置。

让 AI 客户端向模拟盘机器人申请下单，按[五分钟接入 AI 客户端](./ai_connect.md)操作。

## 本机 stdio

在策略项目根目录编译，使用已初始化的研究数据目录及其数据库。

```sh
go build -o bot .
./bot mcp doctor --datadir /path/to/research-data
./bot mcp install --client claude-code --datadir /path/to/research-data
./bot mcp install --client claude-code --datadir /path/to/research-data --apply
```

安装和卸载默认预览，单独指定 `--dry-run=false` 也只预览。只有显式指定 `--apply` 才写入。应用时仅更新受 Banbot 管理的 `banbot` 条目，替换已有文件前会在同目录创建私有备份。配置根目录、客户端子目录和目标文件拒绝符号链接，已有目标须为普通文件。相同参数重复安装时跳过写入。用 `./bot mcp install --client claude-code --uninstall --apply` 删除受管理条目。手工创建的同名服务器会保留。应用后重启或重新加载客户端。

| `--client` | 安装位置 |
| --- | --- |
| `claude-code` | 策略项目根目录的 `.mcp.json`。共享前检查其中的本机路径，并在 Claude Code 中批准项目服务器。 |
| `claude-desktop` | macOS 为 `~/Library/Application Support/Claude/claude_desktop_config.json`，Windows 为 `%APPDATA%\Claude\claude_desktop_config.json` |
| `codex` | `$CODEX_HOME/config.toml`，未设置时为 `~/.codex/config.toml` |
| `cursor` | `~/.cursor/mcp.json` |

`./bot mcp config --client codex --datadir /path/to/research-data` 只打印 TOML 片段，其它客户端使用 JSON。用 `--project-dir` 指定其它策略项目，用 `--binary` 选择已编译的策略二进制，用可重复的 `--config` 指定研究 YAML 文件路径。生成的配置只带路径和权限选择。凭据留在服务端的研究配置或环境变量中。Windows 使用编译后的 `.exe` 和 PowerShell 调用语法。这些 stdio 命令只接受上表四种客户端（`install` 另支持 `auto`）；VS Code、Gemini CLI、Windsurf 和通用客户端使用[一键连接](#一键连接配对码)中的 HTTP 条目。

`doctor` 启动指定的二进制，检查项目和数据目录、MCP 握手、工具权限和策略注册。可加 `--strategy ma:demo` 核对特定策略。启动参数应与安装时一致。

生成的 stdio 配置默认带 `--read-only`。`--read-only` 暴露的工具就是声明为 `read` 等级的研究工具（包括只读的回测产物查询），没有另外维护的名单。需要提交研究任务、下载或取消时，给 `install` 或 `config` 加 `--allow-research-run`，诊断该权限时也给 `doctor` 加同一参数。使用单独的研究数据目录和数据库。生成的配置不开放源码编辑、构建和实盘交易。

### 一步安装

Claude Code 插件（工作流 skills 加只读研究端 MCP，需要 Claude Code 2.1.292 或更新版本）：

```sh
claude plugin install banbot --marketplace banbox/banbot
```

插件的三个路径都可留空：二进制默认用 `PATH` 中的 `banbot`（发布包安装或自己编译的策略程序通常名为 `bot`，请在 `/plugin configure banbot@banbot` 里填它的绝对路径），项目目录和数据目录按下文规则探测。工作区需已完成首次设置（数据目录里有可用配置、数据库可连接），否则服务启动失败。

不用插件时，在策略项目目录执行一条命令写入 MCP 配置并安装 skills（Codex 换成 `--client codex`，skills 写入用户级目录；Claude Code 写入项目的 `.claude/skills`）：

```sh
./bot mcp install --client claude-code --datadir /path/to/research-data --skills --apply --lang cn
```

路径缺省时的探测（`mcp install`、`config`、`doctor`，以及收到空 `--project-dir` 的 `bot mcp`）：项目目录依次取 `BanStratDir`、当前目录、可执行文件所在目录，后两者须同时有 `main.go` 和引用 `github.com/banbox/banbot` 的 `go.mod`；数据目录取 `BanDataDir`。探测不到会报错并给出补法，不猜其它位置。Claude Code 的 `.mcp.json` 只写进当前目录或 `--project-dir` 指定的目录。

更多打包细节见 [packaging/mcp](https://github.com/banbox/banbot/blob/main/packaging/mcp/README.md)；独立 skills 可装入支持 `SKILL.md` 的客户端。

skills 有英文（默认）和中文两种版本，名称相同。插件内置英文版。`get_skill` 与 `get_strategy_research_guide` 传 `lang: "cn"` 返回中文。`bot mcp skills install`、`banbot research install`、`banbot research init` 支持 `--lang en|cn`；`mcp install`、`mcp connect` 带 `--skills` 时同样接受 `--lang`。不传时，`LC_ALL`/`LC_MESSAGES`/`LANG` 或 macOS 界面语言为中文则安装中文版，否则英文版。其中六个 skill（实盘操作、策略迁移、优化、研究和两个脚本 skill）只有英文版。

需要项目指南和只读示例时，可在项目根目录执行以下命令，也可以在「新建策略」时勾选「添加 Agent 指南和只读 MCP 示例」。

```sh
./bot mcp scaffold --project-dir . --apply
```

## Streamable HTTP

```sh
banbot web --datadir /path/to/data
```

`banbot web` 默认在 `127.0.0.1:8001/api/mcp` 提供开发端 MCP，无需额外参数。`--mcp-port` 修改端口，`--mcp=false` 关闭。仅默认端口被占用时只告警，Web 仍会启动；显式指定 `--mcp` 或 `--mcp-port` 时端口冲突会导致启动失败。

客户端类型选 Streamable HTTP，地址填 `http://127.0.0.1:8001/api/mcp`。如果 Web 启动参数带有 `--password`，客户端需为每个请求配置 HTTP Basic Auth，用户名为 `banbot`，密码与开发 Web 相同。

请求只要带了凭证就必须校验通过。错误或已吊销的密钥、错误的密码，或变量未设置的 `Authorization` 头（如原样发出的 `Bearer ${BANBOT_MCP_TOKEN}`）都返回 `401`，不会当作匿名本机客户端。未设 `--password` 时，删掉该请求头（或设置好变量）即可连接。Web 界面端口同理：未设密码时拒绝一切带 `Authorization` 的请求，因此在它前面加了 Basic Auth 的反向代理须去掉该头（nginx：`proxy_set_header Authorization "";`）。

```json
{
  "mcpServers": {
    "banbot": {
      "type": "http",
      "url": "http://127.0.0.1:8001/api/mcp"
    }
  }
}
```

## 一键连接（配对码）

不懂技术的用户只需在研究端 Web 或实盘仪表盘的「连接 AI」页里选择权限级别和客户端，复制生成的「一句话提示词」粘贴给 Claude Code、Codex、Cursor、Claude Desktop、VS Code、Gemini CLI、Windsurf 或其它支持 MCP 的 Agent，Agent 随后执行下面的命令写入自己的配置。提示词里只有 15 分钟有效、只能用一次的配对码，不含长期令牌。

- 条目名固定：研究端 `banbot-research`，单个实盘机器人 `banbot-live-<名称>`，网关 `banbot-fleet`，同一 Agent 同时接入多端互不覆盖。
- 配对码必须由已登录的人创建：研究端为已登录 Web UI（`banbot web`，MCP 默认开启），实盘端为 dashboard 中对该账户有 `admin` 角色的用户并重新输入密码。令牌级别不能超过创建者权限（实盘为 `api_server.mcp.level` 与用户 `mcp_level` 的较小值，未设置即为 `read`；被拒时会指出是哪一项挡住）。研究端令牌最高 `operate`；不带令牌的研究端客户端能做什么见[研究流程](#研究流程)。令牌只是通道：实盘 `trade` 仍受审批和真实账户限制。
- 由连接码得到的密钥，读取权限与创建它的管理员相同，但它提出的申请属于它自己：申请人是 `agent:<密钥 id>`，一个不持有任何账户角色的身份。它只能提出申请。审批规则须写明 `agent:*`（所有配对密钥）或 `agent:<密钥 id>`（见[模拟交易审批](#模拟交易审批)）；之后由该账户的任一管理员（包括密钥创建人）输入自己的 dashboard 密码逐条批准。密钥本身不能批准任何事项，也不能修改规则、密钥或密码。此前签发的密钥按同样方式处理，无需重新配对。吊销密钥、密钥过期或创建人失去 `admin` 角色后，它待审批的申请也不能再批准，密钥的写工具一并失效。脚本提案同样需要规则；密钥能直接做什么见[AI 客户端密钥的范围](#key-limits)。
- 令牌默认有效期：`read` 7 天，`operate` 24 小时，`trade` 8 小时，`operate`/`trade` 最长 24 小时。令牌只以 SHA-256 摘要存放在数据目录 `mcp/tokens.json`（0600），可在 UI 中查看（脱敏）并撤销，撤销立即生效。令牌也受实盘用户的 `allow_ips` 约束。

Agent 执行的命令：

```sh
bot mcp connect <配对码> --client auto --from <服务地址>            # 预览，不消耗配对码
bot mcp connect <配对码> --client auto --from <服务地址> --apply    # 换取令牌并写入配置，随后自检
bot mcp doctor --name banbot-research [--client codex]               # 再次检查：握手、服务名、工具集与级别、令牌有效期；加 --client 会同时确认该 AI 客户端的配置里确实有这个连接
bot mcp skills install --client claude-code --lang cn                # 安装 skills（codex 同理，其它客户端用 --dir）
```

`--from` 是提供 MCP 的地址：`bot web` 的 MCP 端口（默认 `http://127.0.0.1:8001`，不是 Web 界面的 8000 端口），或实盘机器人的仪表盘地址。指向别处时，`connect` 会说明那里是什么、该用哪个地址，配对码不会被消耗。

`--client` 取 `claude-code`、`codex`、`cursor`、`claude-desktop`、`vscode`、`gemini`、`windsurf`、`generic`（只输出配置片段；加 `--apply` 时必须带 `--token-env VAR`，否则拒绝且不消耗配对码）或 `auto`（探测本机已装客户端）。令牌默认以明文写入客户端用户级配置（文件权限 0600，并保存到 `~/.banbot/mcp/<名称>.token`）；加 `--token-env VAR` 则客户端配置里只写环境变量引用（`connect` 仍会保存令牌文件）。项目级配置可能被提交到 git，因此向项目级配置写明文令牌须显式加 `--force`。VS Code 也一样（它的默认位置就是项目内的 `.vscode/mcp.json`）：加 `--token-env VAR`（文件里只写 `${env:VAR}`，并在启动 VS Code 的环境中设置该变量），或加 `--force` 并避免把该文件提交到 git。`--client auto` 时只跳过 VS Code，其他客户端照常配置。`--skills` 只支持 `claude-code` 和 `codex`。非本机的 http 地址须加 `--allow-insecure-http`，建议使用 https。

没有配对码时可手动安装：`bot mcp install --client vscode --role live --name main --url https://host --token-env BANBOT_TOKEN [--account main] --apply`（`--yes` 等同 `--apply`，`--uninstall --apply` 卸载）。`bot mcp config --url ...` 只打印片段。研究端本机令牌：`bot mcp token create|list|revoke --datadir ...`，提升到 `operate` 需要交互式终端。安装器把名为 `banbot-*` 且 URL 以 `/api/mcp` 结尾的 HTTP 条目视为自己管理的，可能替换或删除；其他同名条目保留并报错。Codex 中只修改带它标记的区块。

本机没有 `bot` 时：`curl -fsSL https://raw.githubusercontent.com/banbox/banbot/main/scripts/install/install.sh | sh`（Windows 用 `install.ps1`，均支持 `--dry-run`/`-DryRun`，校验 `checksums.txt`）。需要 Release 附带 `banbot_<tag>_<os>_<arch>.tar.gz`（Windows 为 `.zip`）和 `checksums.txt`，由 `Release Binaries` 工作流（`.github/workflows/release-binaries.yml`）在推送 `v*` 标签时构建上传，也可手动触发补发；缺少这些资产时安装会 404。

## 查看 AI 客户端做了什么（调用记录）

启用 `api_server.mcp.enable` 后，机器人记录到达实盘 `/api/mcp` 入口的工具调用，包括只读调用和被拒绝的调用。账户角色为 `admin` 的仪表盘用户在 **操作审计 → AI 客户端调用** 查看（`GET /api/bot/mcp_calls`）。它不是 MCP 工具，API 密钥也只能用于 `/api/mcp`，因此配对的客户端读不到。

- **记录**：时间、账户、工具名、所需级别（`read`、`operate`、`trade`）与读/写类别、API 密钥 id 与标签（绝不记录密钥本身；登录令牌则为客户端自报名称）、结果（`ok` 或错误码）、耗时和简短错误文本。
- **不记录**：参数与返回结果。错误文本仅拒绝类保留，且掩去参数值、引号内容、路径和数字；其他错误只保留出错字段名。到达工具前就被拒绝的请求（凭据错误、账户或 IP 不允许）不在列表中，仪表盘助手与多机器人网关的调用也不在其中。
- **存储**：数据目录下的 `live-mcp-calls.sqlite`，默认每个账户保留 30 天、20000 条（定期清理，两次清理间条数可短暂超出）。记录不阻塞调用；写不过来时丢弃记录并在页面显示丢失条数。

默认开启（见下表 `call_log.*`）。关闭后已有文件保留，删除它即清除历史。

## 实盘 MCP 配置键

以下键都在机器人配置的 `api_server.mcp` 下。

| 键 | 默认值 | 作用 |
| --- | --- | --- |
| `enable` | `false` | 提供实盘 `/api/mcp` 入口，并让仪表盘助手使用其工具 |
| `level` | `read` | 级别上限 `read` / `operate` / `trade`，未知值按 `read`；实际级别取它与用户 `mcp_level`（默认 `read`）的较低者 |
| `allow_real_account` | `false` | 允许审批操作非 `dry_run` 账户，见[模拟交易审批](#模拟交易审批) |
| `approvals.enable` | `false` | 接受审批申请 |
| `approvals.blocked` | `false` | 拒绝新申请和批准 |
| `approvals.node` | 无 | 稳定的节点标识，启用审批时必填 |
| `approvals.rules` | 空 | 每个账户与申请人一条规则 |
| `approvals.rules[].daily_max_calls`、`daily_max_notional` | 未设 | 每个 UTC 日的派发次数与名义金额上限；真实账户必填 |
| `approvals.rules[].valid_from`、`valid_until` | 未设 | 规则的 RFC3339 有效期；真实账户必填 `valid_until` |
| `approvals.rules[].reduce_only` | `false` | 只允许 `pause_entries`、`close_order`、`close_all_orders`、`disable_job` |
| `approvals.rules[].allow_symbols` | 空 | 在 `pairs` 之上再加一层品种白名单 |
| `approvals.rules[].allow_params` | 空 | `set_job_params` 允许的参数名及 `min`/`max`；空表示不另加限制 |
| `approvals.slippage_buffer` | `0` | 名义金额估算的价格缓冲，`0`–`0.1`；`0` 表示 `dry_run` 不加、真实账户 `0.005` |
| `approvals.max_consecutive_failures` | `0` | 连续这么多次派发失败或结果未知即熔断；`0` 表示真实账户 3 次、`dry_run` 关闭 |
| `call_log.disable` | `false` | 停止记录 AI 客户端调用 |
| `call_log.retention_days` | `30` | 调用记录保留天数，1–365 |
| `call_log.max_rows` | `20000` | 每账户保留条数，1–200000 |
| `gateway_read.token_env` / `token_file` | 无 | 网关只读入口的节点凭据，二者必填其一 |
| `gateway_read.grants` | 无 | 网关主体 → 可读账户 |
| `gateway_link.enable` | `false` | 主动连接网关 |
| `gateway_link.url`、`node_id` | 无 | 网关地址（`wss://`；`ws://` 仅限回环）和节点令牌绑定的节点 ID |
| `gateway_link.label` | 空 | `list_nodes` 中的显示名 |
| `gateway_link.token_env` / `token_file` | 无 | 节点令牌，二者必填其一 |
| `gateway_link.dashboard_url` | 空 | 审批链接与通知使用的仪表盘公开地址；连接未启用时也生效 |
| `gateway_link.grants` | 空 | 可选的主体 → 账户白名单；空表示接受网关授权的任意主体 |
| `gateway_link.write_actions` | 空 | 接受网关作为审批申请提交的写工具；空则全部拒绝 |

## 独立实盘只读网关

用 `banbot mcp gateway --config /run/gateway/gateway.json` 启动独立进程。Streamable HTTP 的默认端点为 `http://127.0.0.1:8010/api/mcp`。非回环监听须显式配置 `"behind_trusted_proxy": true`，并在部署网络中限制为仅可信代理可达。客户端每次请求携带 `Authorization: Bearer <client-token>`。远程访问通过 HTTPS 反向代理接入。

在每个机器人上启用专用只读入口，为绑定账户配置独立的节点凭据和主体授权。

```yaml
api_server:
  enable: true
  mcp:
    gateway_read:
      token_file: /run/secrets/robot-read-token
      grants:
        observer: [paper]
```

用 `openssl rand -hex 32` 为每个机器人生成不同的随机凭据，再从该节点的 `token_file` 或 `token_env` 向网关注入相同值。远程机器人使用 HTTPS URL。网关另有客户端令牌清单，校验 SHA-256 摘要、audience 和有效期（上限由网关配置 `max_token_hours` 决定，默认 24 小时，最长 720 小时，可随时撤销）。客户端须获准访问目标节点和账户，且主体须获机器人授权。原子替换清单可轮换或撤销令牌。完整配置和生成命令见仓库的 `docker/gateway.md`。

调用 `list_nodes` 获取可用节点和账户，读取时显式选定两者。节点检查已绑定的执行账本是否属于所选账户。订单下一页把顶层 `source.next_cursor` 作为 `cursor` 传回，游标为 `null` 表示已到末页。网关绩效查询最多覆盖 31 天。结果包含节点、来源及网关取数时间，`cached: true` 表示命中缓存。工具错误使用共用 MCP 错误字段。过载返回 `rate_limited`，节点超时或不可用返回 `unavailable`，两者均提供重试建议。

### 机器人主动注册与一个入口管理多台机器人

机器人在 NAT 后时，可让机器人主动连到网关。在网关主机为每个机器人签发一个节点令牌，明文只显示一次：

```bash
banbot mcp gateway node-token issue --file node-tokens.json --node-id paper-eu --account paper --label "Paper EU" --days 90
```

网关配置加入 `"node_token_file": "/run/gateway/node-tokens.json"`，机器人配置：

```yaml
api_server:
  mcp:
    gateway_link:
      enable: true
      url: wss://gateway.example.net
      node_id: paper-eu
      token_file: /run/secrets/paper-eu.nodetoken
      dashboard_url: https://paper-eu.example.net
```

一个连接上报机器人服务的全部账户，节点令牌与 `grants` 须覆盖这些账户。机器人断线会自动退避重连，网关 45 秒收不到心跳判离线，撤销节点令牌（`node-token revoke`）后连接在数秒内断开。`list_nodes` 显示每台机器人的 `label`、`online`、`last_seen`。Agent 只需连接一个 `banbot-fleet` 入口：`get_fleet_overview`、`get_fleet_risk`、`list_fleet_orders` 一次汇总所有在线机器人，部分机器人失败时返回 `partial: true` 和各自的错误。

#### 写操作只提交申请

给客户端令牌加 `write_actions`，并在机器人 `gateway_link.write_actions` 列出同样的动作，Agent 才能通过网关提交 `set_trading_switch`、`close_order` 等审批申请。网关不提供批准、拒绝或执行：申请以本机用户 `gateway:<主体>` 的身份进入机器人本地审批，仍须管理员在该机器人的 dashboard 批准，返回的 `approval_url` 指向该机器人的 dashboard。`trip_kill_switch` 可经网关触发以自我保护，重置只能在机器人本地完成。

#### 配对码

网关配置 `pairing_file`、`public_url`、`admin_token_file` 后，运维用 `banbot mcp gateway pair --config gateway.json --level read --client claude-code` 生成一次性配对码和可粘贴的提示词，Agent 凭配对码换取令牌，一次安装即可长期使用。

## 连接说明、错误提示与操作标注

连接时，研究端、实盘机器人和网关各自返回一段服务端说明（MCP `instructions`）：先调用哪些只读工具、写操作如何批准、数字须引用工具结果。只开放部分工具时（如 `--read-only`），说明末尾会注明，资源与提示仍可使用。

工具失败时，`error.next` 给出建议的下一步（权限不足、限流、状态冲突、执行中、未找到等情况）。删除数据、平仓、停用或暂停、取消任务、启停部署的工具带 `destructiveHint` 标注，客户端可据此在调用前向你确认。标注只是提示，权限级别和审批仍由服务端执行。
研究任务类工具（回测、优化、比较、数据任务）遇到参数或配置不合格时会返回具体原因（如 `run_policy is required`），其中的服务器目录已去除。内部故障只返回错误 ID，可在服务端日志中按 ID 查找。

## AI 决策工具

实盘机器人提供 `get_advice_status`、`list_advice`（传 `id` 读取单条决定的输入与原文）和 `score_advice`，均为 `read` 级并限定在请求账户。结果中模型撰写的文字是不可信数据。没有任何 MCP 工具能推送姿态。字段与规则见 [看板 API](../guide/dashboard_api.md#ai-决策)。

## 研究端破坏性操作的批准

`apply_setup_config`、`delete_bt_reports`、`manage_strategy_file`（删除）、`run_data_maintenance`（全部动作）、`start_deploy`、`stop_deploy` 不会凭 MCP 客户端一句话执行：

1. 不带 `confirm` 调用。返回 `confirmation_required`、`confirm_id`、`confirm_url`（`bot web` 监听地址上的 `/ai#confirm=<id>` 页面；监听 `0.0.0.0` 时链接写 `127.0.0.1`，从其他机器打开请换成实际主机）、`expires_at_ms` 和按目标当前状态生成的 `preview`，不做任何改动。
2. 用户打开链接批准或拒绝。卡片会写明发起请求的客户端（访问密钥的标签，或客户端自报的名称），导航项上显示等待处理的数量。决定接口不接受 API 令牌，也没有 MCP 工具能调用它；但它无法区分 Web 页面与其他能向 `bot web` 发请求的本机程序（设了 `--password` 时须知道密码）。
3. 原样重复同一调用（含 `idempotency_key`），加上 `confirm_id`。

确认 5 分钟过期、只能用一次，绑定工具、参数和目标状态：目标变化返回 `conflict`。传 `confirm: true` 一律拒绝。stdio（`bot mcp`）下没有可批准的 Web 界面，这些工具返回 `forbidden`，请改用 `bot web`，或直接用 Web 界面和命令行。确认只存内存，每个进程最多 50 个。

`apply_setup_config` 的预览逐项列出将变化的设置，密钥已遮盖。

研究端启用脚本不同：由客户端回传指纹（`confirm_fingerprint`）确认，研究节点上没有人参与。

## 研究流程

1. 用 `get_kb` 和 `list_strategies` 了解引擎和可用策略。用 `get_config_schema` 查询配置字段类型。
2. 用 `get_data_coverage` 检查数据。用 `query_series` 读取原始时序值，并将响应中的 `source.next_cursor` 作为下一页的 `after_ms`。查询时间使用 Unix 毫秒。K 线自定义列填在 `fields` 中。
3. 将 YAML 以内联 `configs` 传给 `backtest_preflight`。用 `submit_backtest` 提交，随后按任务 ID 调 `get_task`。下载用 `submit_data_download`。重试同一次提交时保留同一个 `idempotency_key` 和原参数。`configs` 叠加在工作区配置（`config.yml`、`config.local.yml`、服务端的 `--config` 文件）之上，只需写出有差异的部分，客户端无需任何凭据。`database.url` 和 `database.sid_registry_url` 由工作区提供且不返回；自己写了 `database.url` 则以它为准，工作区的这两个连接串都不再使用。省略、留空或掩码（`••••••••`）的 `database.url` 表示用工作区的；其他位置出现掩码会被拒绝，错误中指明键名。工作区的其他凭据不带入回测：账户密钥、邮件、通知渠道、`signal_push`、`api_server`、`llm_models`、市场与交易所 `options`，以及其他看起来像凭据的键或值。`markets`、`accounts`、`wallet_amounts`、`pair_params`、`pairs`/`pairlists`、`stake_amount`/`stake_pct` 一旦填写即整体替换工作区的值，其他映射逐键合并。`backtest_preflight`、`submit_backtest`、批量与网格工具以及带内联 `configs` 的 `submit_optimize` 都按此处理，因此预检通过即可提交；`rerun_backtest` 只从工作区取数据库设置。文件按 `paths` 顺序生效、后者覆盖前者（默认 `config.yml`、其他文件、`config.local.yml`）。预检通过只说明配置有效：`data_check` 写明数据覆盖检查到什么程度（覆盖只报告不强制）；有缺口时，除非设了 `bt_no_kline_download`，回测会自行下载缺失的公开 K 线，`next` 给出下一步。
4. 用 `compare_backtests` 比较 2 至 8 个回测。用 `submit_optimize` 提交优化并通过 `get_optimize_trials` 查看试验和滚动窗口。读取下一页时，将 `source.next_cursor` 作为 `cursor` 传回工具。用 `cancel_task`（`task_id`）取消排队或本实例运行的回测、优化、下载和导入。`list_backtests`、`list_tasks`、`search_backtest_logs` 等列表工具把结果中的 `source.next_cursor` 作为 `cursor` 传回即可翻页。

使用 stdio 提交任务时，在任务结束前保持客户端的 Banbot 进程开启。`banbot web` 默认允许回环客户端编辑策略源码和触发构建（`--mcp-write` 默认开启，传 `--mcp-write=false` 改为只读/运行）；stdio 命令 `bot mcp` 默认不开启，需要时显式加 `--mcp-write`。保存源码时传 `get_strategy_source` 返回的 `digest`。旧版本策略可先用只读的 `migrate_strategy_source` 预览自动迁移到当前 API（返回迁移后的 `source`、原文件 `digest` 和 `applied`/`skipped`/`review` 清单，不写盘），确认后用该 `digest` 调 `save_strategy_source`；流程见 `banbot-migrate-strategy` skill。

不带 API 令牌的本机 stdio 和直连回环 HTTP 客户端具有 `run` 权限，可使用全部 `read` 工具，并提交、重跑或取消任务。`--mcp-write` 另外给予 `edit` 权限：`web` 默认开启，`bot mcp` stdio 默认关闭。研究端 API 令牌把连接限制在 `run`（`operate` 令牌）或 `read`（`read` 令牌），因此在 `bot web` 上，配对的客户端权限低于不带令牌的回环客户端。经转发的 HTTP 请求须通过 Basic Auth 或 API 令牌，仅获得 `read` 权限。反向代理须保留 `Forwarded` 或 `X-Forwarded-For` 等转发头。

**不设密码时，API 密钥并不是沙箱。** 没有 `--password` 时，本机上的程序可以不带密钥直接经回环地址连接，在 `bot web` 下得到 `edit` 权限。设置密码的方法：用 `bot web --password <密码>` 重启，然后重新配对或配置 HTTP Basic Auth；此后请求必须带密码或密钥，带密钥时只能使用密钥的级别。

保存 `submit_backtest`、`rerun_backtest` 或 `submit_optimize` 返回的任务 ID。重新连接后可用同一 ID 调用 `get_task`。响应包含阶段 `stage`、进度 `progress`、更新时间 `updated_at_ms`、终态标记 `terminal`、可用的产物 URI 和重试建议；失败任务另有 `failure`：错误首行（不含密钥与服务器目录）。支持进度通知的客户端可设置 `_meta.progressToken` 并传入最多 5000 毫秒的 `wait_ms`。断线后按 ID 轮询可恢复最新已保存状态。stdio 任务依赖宿主进程，异常中断的下载可能保留最后保存的状态。已结束任务的 `run_progress` 只有 `elapsed_ms`。运行中任务的 `run_progress` 含已用时 `elapsed_ms`、`progress` 的含义 `progress_basis`（加权流程阶段，不是 K 线条数，不估算剩余时间），纯时序回测回放阶段还有 `replay_pct` 和估算的模拟日期 `simulated_date`。

结果用 `get_backtest_report_snapshot`（几 KB：核心指标、失真警告、运行卡片）或 `get_backtest_summary`（约 10 KB：全部标量指标、警告、运行卡片）读取。摘要把省略的部分列在 `omitted_bytes` 中，用 `include` 追加：`equity`（权益与收益序列，可超 300 KB）、`groups`（分组明细，约 30 KB）、`symbols` 或 `all`（可超 500 KB）。订单用 `get_backtest_orders` 分页读取。

没有处理任何 K 线的回测仍以完成状态结束，但任务视图（`get_task`、`list_backtests`）、两个报告工具带 `no_data: true` 与 `no_data_reason`（含下一步 `next`）；这种结果不能当作“0% 收益”引用。`run_facts` 给出处理 K 线数、订单数和区间天数。`compare_backtests` 把这类任务的指标置空并给出 `NO_DATA` 警告，按指标排序时排在最后，也不能从它生成部署预览。

用 `submit_backtest_batch` 或 `submit_backtest_grid` 每批提交最多 64 个回测，再用 `get_backtest_batch` 查任务 ID。支持资源的客户端可发现版本化知识与配置 schema，通过 `banbot://reports/v1/backtests/{task_id}/config` 和 `/summary` 读取已授权的脱敏快照。原有知识和 schema 工具仍可用。开发端提供 `backtest_review`、`optimization_review` 提示。实盘端提供 `readonly_inspection` 提示及账户隔离的订单、成交、因子、停机和审计工具。

用 `list_tasks` 查找研究、构建、下载和导入任务，再用 `get_task_center_status` 或 `banbot://tasks/v1/{task_id}/status` 按 ID 查询状态。如果开发 Web 在回环地址启用密码保护与托管部署，直接连接并通过认证的 MCP HTTP 客户端还可用 `list_deployments` 和 `get_deployment` 查询模拟部署。

在实盘 MCP 中，`get_inspect_result` 和 `banbot://live/v1/inspector/latest` 读取所选账户最近保存的巡检发现。`list_operations` 可查找自己近期的审批 ID（返回 `{items, next_cursor}`，用 `cursor` 翻页），`get_operation` 返回指定审批详情。

用 `banbot://reports/v1/optimizations/{task_id}/trials` 读取优化试验首屏，后续页使用 `get_optimize_trials`。

工具响应含 `request_id`。调用失败时读取 `error.code`、`error.retryable` 和 `error.retry_after_ms`。`in_progress` 表示仍在执行，`rate_limited` 表示限流，`not_found` 表示未找到，`forbidden` 表示权限不足。

## 从外部源码研究策略

准备本地只读历史行情、同市场的 Banbot JSON 规则快照和 Go 工具链。用 CLI 或 `research_init` 生成 schema 3 的私有 Go 工作区。使用本地 Banbot checkout 时，在初始化命令加 `--banbot-source /abs/banbot`。

```sh
banbot research init ./external.pine ./research-run --config ./research.yml --markets ./markets.json --protocol default --lang cn
./research-run/workspace/build.sh
cd ./research-run/workspace
```

Codex 已可从 `.agents/skills/strategy-research` 加载，工作区的 `.codex/config.toml` 加入以下内容。把 `/abs/research-run` 换成实际路径。

```toml
[mcp_servers.banbot]
command = "/abs/research-run/workspace/banbot"
cwd = "/abs/research-run/workspace"
args = ["mcp", "--datadir", "/abs/research-run/workspace/data", "--project-dir", "/abs/research-run/workspace", "--mcp-write"]
```

Claude Code 从工作区运行 `banbot research install .claude/skills --lang cn`，将以下条目合并至项目 `.mcp.json`。

```json
{
  "mcpServers": {
    "banbot": {
      "command": "/abs/research-run/workspace/banbot",
      "args": ["mcp", "--datadir", "/abs/research-run/workspace/data", "--project-dir", "/abs/research-run/workspace", "--mcp-write"]
    }
  }
}
```

> 用 Banbot 的 strategy-research skill，把 ../source.md 实现并完整研究，输出通过 check 的 UPI 报告。

也可在常用项目执行 `banbot research install .agents/skills --lang cn`。用 `get_strategy_research_guide`（传 `lang: "cn"`）读取技能和参考。MCP 从策略项目父目录访问 run。初次用 `research_init` 创建目录时，启动参数须给出允许位置 `--research-root /abs/research-runs`。回测从新工作区连接，使用私有任务库。构建后重新连接工作区二进制。

默认路径依次做转换、编译、短跑、跨周期筛选、调参、冻结留出与报告。`smoke` 减少试验预算，`light` 只做转换、编译、短跑和报告。用 `research_set_protocol` 或 CLI `research set-protocol` 带理由调整。偏离记录进指标和报告，并影响评级与置信度。`timeframes_changed` 表示候选周期列表变化，`screen_minimum_reduced` 表示筛选下限低于默认值。

用 `research_plan` 的 `plan` 或 `banbot research plan RUN_DIR PLAN.json` 单独提交 `{"withdraw":{"id":"screen-15m","reason":"候选周期已移除"}}`，可撤销没有任务或预检等产物的行。撤销理由写入历史，名额重新可用。`research_advance` 和 `research_revalidate` 每次提交或轮询一个试验。在线 `research_audit` 同步查询成交价域，每根 K 线各有 5 秒超时，整个审计遵从客户端的取消或截止时间。超时后可用相同参数重试。

用自己信任的官方二进制运行 `banbot research check RUN_DIR`，只需要 run 产物即可复算可离线部分，并看到跳过的外部检查。验收以时序回测账本为准。指标登记保存在每个 run 的 `metrics-registration.json`，可用 `banbot research summary --registered RUN_DIR [RUN_DIR...]` 汇总。随技能安装的可选 Python 分析工具包括成交分析 `verify_fills.py`、TimescaleDB 覆盖检查 `coverage.py` 和随机入场基准 `random_entry_baseline.py`。

## 浏览器助手

在开发 Web 或实盘仪表盘右上角打开「助手」。在服务器配置的 `llm_models` 中添加一个 GLM 或 OpenAI 兼容模型，将密钥通过环境变量配置，然后重启服务器。

```yaml
llm_models:
  assistant:
    api_type: openai
    name: your-tool-calling-model
    base_url: https://your-provider.example/v1
    api_key: ${BANBOT_ASSISTANT_API_KEY}
```

助手默认使用按配置键排序的首个可对话模型，有多个条目时可在抽屉中选择。开发助手可使用研究工具。实盘助手要求启用 `api_server.mcp.enable`，并受服务器及当前账户登录用户的权限级别约束。`api_type: anthropic` 的条目不能用于助手，会显示为不可用。

会话保存在服务端的 `<datadir>/agent/sessions.sqlite`，仅创建它的账户与登录用户可见，最后一次使用后保留 30 天，可在抽屉中删除。关闭页面后运行仍会继续（最多 16 轮模型调用、5 分钟），但从那一刻起只能读取：会改动内容的步骤不执行，会话中记录下来，需要时请重新提出；已经开始的改动会完成。重新打开抽屉即可阅读，点“停止”结束。每个会话有两个默认关闭的开关：

- **提交的任务完成后继续**（研究端）：助手提交的回测或优化结束后，查看结果并把结论写入会话。一个任务最多等待 7 天。
- **每天一次只读检查**（最多 5 个会话）：服务运行时每 24 小时检查一次。

两者只使用只读工具，不能提交、修改或交易任何内容。模型未设置 `agent_share_trading_data: true` 时读不到结果，结论只能说明任务已结束。

每条回答下方列出本轮查询过的工具，或注明未查询任何数据。带虚线下划线的数字表示在这些工具结果中没有找到。它仅是提示：不代表该数字错误，没有下划线也不代表已被证实。

助手默认在浏览器内显示订单、余额、持仓等交易数据，读取到的策略源码同样默认只在浏览器。聊天消息仍发送给模型。需要让模型读取时，在助手选用的模型下显式设置 `agent_share_trading_data: true`（交易数据）或 `agent_share_strategy_source: true`（策略源码）并重启服务，两者互不影响。保存的会话只含模型收到过的内容，被挡下的结果在刷新后不可查看。抽屉显示当前设置。开发助手的下载任务引用可打开品种、时间窗和状态详情。

## 让 AI 客户端配合模拟交易 {#paper-ai}

一份完整的模拟交易配置：AI 客户端可以查看运行情况，经你批准后暂停开仓或平仓。使用公开行情，不需要交易所密钥或模型密钥。

```yaml title="paper_ai.yml"
name: my-bot                       # 每个机器人取不同的值
env: dry_run                       # 模拟账户，不下真实订单
markets:
  crypto: {venue: binance, type: linear}
base_currency: USDT
pairs: ['BTC/USDT:USDT', 'ETH/USDT:USDT']
wallet_amounts: {USDT: 10000}
stake_amount: 100
leverage: 2
run_policy:
  - {name: 'examples:ma_cross', engine: time_series, run_timeframes: [1m]}
accounts:
  user1: {}
database:
  db_type: timescale
  url: ${BOT_DATABASE_URL}
  auto_create: true
api_server:
  enable: true
  bind_ip: 127.0.0.1
  port: 8001
  jwt_secret_key: ${BOT_JWT_SECRET}
  users:
    - {user: user1, pwd: '${BOT_PASSWORD}', acc_roles: {user1: admin}, mcp_level: operate}
  mcp:
    enable: true
    level: operate
    gateway_link:
      dashboard_url: http://127.0.0.1:8001   # 使审批链接为完整地址
    approvals:
      enable: true
      node: my-bot
      rules:
        - principal: "agent:*"     # 所有配对密钥
          account: user1
          actions: [pause_entries, close_order]
          pairs: ['BTC/USDT:USDT', 'ETH/USDT:USDT']
          strategies: ['examples:ma_cross']
          max_order: {USDT: 200}
          max_cumulative: {USDT: 400}
          max_calls: 10
          max_in_flight: 1
          daily_max_calls: 20
```

```sh
export BOT_DATABASE_URL='postgresql://user:password@127.0.0.1:5432/banbot?sslmode=disable'
export BOT_JWT_SECRET="$(openssl rand -base64 48)" BOT_PASSWORD='<12个字符以上>'
./bot trade --datadir "$PWD/data" --no-default --config paper_ai.yml
```

然后在 `http://127.0.0.1:8001` 用 `user1` 登录（界面需先用同一 `--datadir` 执行一次 `bot tool install-ui`），打开「连接 AI」，选择 `operate`，把生成的提示词交给 AI 客户端。它的平仓、暂停请求出现在「审批」页，由你输入密码决定。

## 模拟交易审批

实盘 MCP 写工具和仪表盘助手可在使用运行时依赖且 `env: dry_run` 的机器人上发起审批。真实账户还需设置 `api_server.mcp.allow_real_account: true`、运行时恰有一个可交易账户，且每条规则带齐 `max_order`、`max_cumulative`、`daily_max_notional`、`daily_max_calls`、`max_calls`、`max_in_flight`、`pairs`、`strategies` 和不超过 30 天后的 `valid_until`；否则审批保持关闭，启动日志说明原因。开放申请时，将 `api_server.mcp.enable`和 `api_server.mcp.approvals.enable` 都设为 `true`，并为 `api_server.mcp.approvals.node` 设置稳定标识，长度为 1–64，只能使用 ASCII 字母、数字、下划线或连字符。

在 `api_server.mcp.approvals.rules` 中，每个 `account` 和 `principal` 组合须配置且仅配置一条规则。`principal` 指明申请人，有两种写法：

- 经连接码接入的 AI 客户端：`agent:*` 表示所有配对密钥，`agent:<密钥 id>` 表示单个密钥（ID 显示在审批页和“连接 AI”页的密钥列表中）。密钥自己的规则优先于 `agent:*`。`agent:*` 的限额（次数、待审批条数、每日与每小时金额）由所有配对密钥共享，多配对一个密钥不会增加额度；真实账户上任一密钥有结果未决的申请时，所有密钥暂停申请。
- 用 JWT 的人或脚本：其 API 登录用户名。该用户在所有可访问账户上只应持有 `guest` 等只读仪表盘角色，`mcp_level` 须足够。持有 `admin`、`operate` 或 `trade` 角色的登录不能提交申请。

```yaml
api_server:
  mcp:
    enable: true
    level: trade
    approvals:
      enable: true
      node: my-bot
      rules:
        - principal: "agent:*"
          account: acc
          actions: [pause_entries, close_order]
          pairs: ['BTC/USDT:USDT']
          strategies: [my_strategy]
          max_order: {USDT: 100}
          max_cumulative: {USDT: 300}
          max_calls: 10
          max_in_flight: 1
```

请求被拒时会说明原因：挡住它的配置键和本次请求中违规的值（密钥 id、交易对、策略，或某项限额及已用量），只提及适用于申请人的那条规则。交易对与机器人的品种名精确匹配：U 本位永续是 `BTC/USDT:USDT`，不是 `BTC/USDT`。

服务器的 `api_server.mcp.level` 须允许所请求的动作；密钥还受密钥级别和创建人 `mcp_level` 限制。处理审批需要对该账户有 `admin` 角色的仪表盘登录。`refresh_wallet` 和 `start_trade_download` 不经审批即执行，JWT 登录调用它们需要账户角色 `operate` 或 `admin`，配对密钥见下节。

| MCP 工具 | 所需级别 | 规则的 `actions` 值 |
| --- | --- | --- |
| `set_trading_switch` | `operate` | `pause_entries` 或 `resume_entries` |
| `close_order` | `operate` | `close_order` |
| `close_all_orders` | `trade` | `close_all_orders` |
| `force_enter` | `trade` | `force_enter` |
| `set_job_params` | `trade` | `set_job_params` |
| `set_job_enabled` | `trade` | `enable_job` 或 `disable_job` |

在 `pairs` 和 `strategies` 中填写允许的确切品种和策略名。涉及名义金额的操作需按币种设置正数 `max_order` 和 `max_cumulative`。平仓使用品种的报价币，手动入场使用 `legal`。`max_order` 限制单个目标，`max_cumulative` 限制过去一小时内占用派发额度的预览名义金额之和。`max_calls`（1–600）分别限制过去一小时内的申请数与派发数。`max_in_flight`（1–8）限制尚未记录结果的派发数。每个节点和账户下，每位申请人最多同时持有 10 条未过期的待审批请求。

1. 通过配对的 AI 客户端或仪表盘助手申请写操作，或携带 `X-Authorization: Bearer <JWT>` 和 `X-Account` 调用实盘 `POST /api/mcp`。传入最长 128 字节且不含空白或控制字符的 `idempotency_key`。响应包含 `approval_id`、`approval_url`、影响预览及两分钟有效期。`api_server.mcp.gateway_link.dashboard_url` 填了打开仪表盘用的地址时（连接未启用也生效）链接为绝对地址；否则只给路径，并在 `approval_url_note` 中说明。新申请及其结果以 `approval_notify` 消息发送，模拟和真实账户都发（模拟账户文本以 `[dry run]` 开头）；通知渠道的 `msg_types` 留空或包含 `approval_notify` 时才会送达。同键且相同的请求返回原审批。`confirm: true` 会被拒绝。
2. 以同账户、且不是申请人的管理员身份，从仪表盘打开「审批」，或通过助手的「查看审批」进入详情。密钥提出的申请会写明是哪个密钥、由谁创建，创建人本人可以处理。核对账户、动作、参数、目标和名义金额，然后重新输入自己的仪表盘密码以批准或拒绝。目标集合变化或风险敞口增加可使预览失效。助手在浏览器内显示预览，作为写工具结果发给模型的只有审批引用和待确认标记。
3. 刷新审批详情，或由申请人用 `get_operation` 按审批 ID 查询。机器人启动时及运行期间会对账。派发中断且两分钟后仍缺少证据时，释放该派发的并发额度并显示**需人工核实**。原审批保留在账本中，对账不会重发订单。
4. 对于**需人工核实**，核对审批详情和机器人订单。不是申请人的同账户管理员可点击**人工标记已核实**并重新输入仪表盘密码。审批详情记录核实人和时间，成交以订单视图为准。

在机器人配置中设定 `api_server.mcp.approvals.blocked: true` 可阻止新申请和批准。机器人运行期间，可在数据目录创建 `mcp-approvals.block` 即时阻断，无须重启。审批库保持打开时仍可查看已有记录。
### AI 客户端密钥的范围 {#key-limits}

**脚本提案和脚本变更需要规则。** 规则的 `actions` 写明 `script_preauth`（`propose_script_preauth`，预授权提案）或 `script_change`（需要确认的 `activate_script`、`rollback_script`、`disable_script`），密钥级别为 `trade`，否则拒绝；缺省没有任何动作放行。批准和执行时重新检查密钥级别、创建人角色与规则。网关主体（`gateway:<subject>`）提交提案同样需要写明它的规则。

- 启用须指明版本或哈希，批准的就是那一份代码。
- `signal` 脚本须给出非空的 `symbols`，全部在规则的 `pairs`（及 `allow_symbols`）内，并覆盖脚本 `meta.subs` 的全部品种。
- 其它脚本（策略等）作用于哪些品种由运行配置决定，不受品种限制；规则的 `strategies` 须写明 `js:<脚本名>`。
- 停用脚本只需要规则。
- 服务多个账户的进程里各账户共用一份脚本注册表，密钥的脚本变更一律拒绝，须由人操作。
- 预授权提案须指定 `strategies` 内的 `carrier`，品种在规则内，`max_cost` 不超过对应币种的 `max_order`，有效期不超过规则的 `valid_until`。同一密钥（`agent:*` 规则下为全部密钥合计）已生效与待批准的授权加在一起：每日金额不超过规则 `daily_max_notional`，每日次数不超过 `daily_max_calls`（规则未设则不能提预授权）。

每个密钥最多 4 条待处理提案，全部配对密钥合计 12 条，每个申请人 10 条，队列总数 20 条；每小时提案数受规则 `max_calls` 限制（`agent:*` 下单个密钥至多一半）；相同内容的重复提案返回原提案。提案只保存在内存中，机器人重启后全部丢弃，不能再批准。审计记录写明申请人 `agent:<密钥 id>`。

**密钥不经逐次审批能做的事**（其余写操作都只提交申请）：

- `put_script`（保存脚本）、`script_run`（试运行）；不需要确认的 `activate_script`、`rollback_script`、`disable_script`（只读或仅发通知的脚本；服务多个账户时同样拒绝）。保存而未启用过的版本不会因回滚生效。
- `revoke_script_preauth`：撤销本密钥提出的预授权规则；人写的和其它密钥提出的撤销不了。
- `trip_kill_switch`：触发紧急停止（`operate`），立即生效，不经审批；已触发时再次调用没有效果。
- `refresh_wallet`（`operate`，每密钥每分钟 6 次）、`start_trade_download`（`operate`，每密钥每小时 10 次）、`get_trade_download`（`operate`，返回带下载链接的结果）。`read` 密钥不能调用这三个。只能取本密钥发起的下载链接，机器人重启后须重新发起。

创建人失去账户 `admin` 角色后，它的密钥只能读取。

> **注意：紧急停止或预授权失效也会挡住脚本平仓。** 熔断触发后，或脚本的预授权规则被撤销、过期后，脚本的平仓请求同样被拒绝，脚本开出的仓位可能因此无人处理。`operate` 密钥可以触发熔断和撤销规则。遇到这种情况请在 dashboard 或交易所手动平仓。

**吊销密钥不会撤销已经批准的东西。** 已批准的预授权规则和已启用的脚本保持有效，需要在“AI 安全”页撤销规则、在脚本页停用脚本。

用户名和账户名不能以 `agent:` 开头；规则里形似 `agent:` 的误写（大写、首尾空格、全角冒号）是配置错误。`agent:*` 覆盖现有及以后配对的所有密钥，真实账户上使用时启动日志会给出警告。

#### 升级时会改变的行为 {#key-upgrade}

- 规则原先写明密钥创建人（一个没有账户角色的用户名）即可让它的配对密钥提交申请，现在会被拒绝；规则须改写为 `agent:*` 或 `agent:<密钥 id>`。
- 密钥的 `get_operation`、`list_operations` 只看得到密钥自己的申请，看不到创建人的。
- 密钥提交脚本提案或脚本变更需要上述规则。
- `read` 密钥不能再调用 `get_trade_download`，密钥也取不到别人发起的下载。
- 密钥只能撤销自己提出的预授权规则。
- 密钥启用脚本须指明版本或哈希；回滚（含自动回滚）只回到曾经启用过的版本。
- MCP 请求（含读取）按 `X-Account` 检查账户权限和密钥范围。

## Agent 设置

从开发导航、仪表盘侧栏或助手面板中打开「Agent 设置」。页面显示所选账户、可见工具、权限级别、已配置的模型（不可用时注明原因）与两个数据外发开关。「测试连接」向已配置模型发送固定消息，并在失败时显示原因类别。

对话失败时，助手会说明失败类型：凭据被拒、找不到模型或接口地址、服务不可达、限流、超时或应答无法使用。服务器日志有一条 `assistant request failed`，包含模型条目和 HTTP 状态，不含密钥。缺少 `api_key` 的模型（包括引用的环境变量未设置）显示为不可用，助手不会显示为就绪。只有本机或私网内的接口（如本地 Ollama）可以不填密钥。外部 MCP 客户端自行决定如何使用工具结果。

选择客户端（Claude Code、仅 stdio 的 Claude Desktop、Codex、Cursor、VS Code、Gemini CLI、Windsurf 或通用客户端），将复制的条目合并到对应配置文件。开发端支持本机 stdio，默认启动的 Streamable HTTP 也可生成片段（`--mcp=false` 关闭）。开发 HTTP 启用密码时，在客户端环境中将 `BANBOT_MCP_AUTHORIZATION` 设为 `Basic ` 拼接 `banbot:<Web 密码>` 的 Base64 编码。实盘 MCP 需在机器人配置中启用 `api_server.mcp` 并重启。将 `BANBOT_MCP_AUTHORIZATION` 设为 `Bearer ` 拼接有效的 JWT，并将 `BANBOT_MCP_ACCOUNT` 设为所选账户。

## 策略项目 AGENTS.md

```markdown
## Banbot Agent 接入

- 连接 MCP 服务 banbot，使用本机命令 banbot mcp --datadir <数据目录> 或 Streamable HTTP 地址 http://127.0.0.1:8001/api/mcp。
- 调用 list_skills 并用 get_skill（lang: "cn"）读取 banbot-research、banbot-optimize 或 banbot-live-ops。回测结论引用任务 ID。
- 提交后轮询 get_task。重试时复用同一个 idempotency_key 和参数。
- 实盘巡检使用只读工具。模拟交易写操作先发起审批，引导审批人打开仪表盘链接，再通过 get_operation 按 ID 查询结果。
- 配置文件原文、API key 和账户凭据应留在服务器上。
```
