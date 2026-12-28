---
title: "五分钟接入 AI 客户端（模拟盘）"
---

本页带你从一个新工作区走到「AI 客户端可以申请模拟盘下单」。全程不涉及真实资金：新工作区运行在 `env: dry_run`，AI 客户端只能提出申请，每一笔由你批准。

需要准备：`bot` 可执行文件、一个[数据库](../guide/database.md)，以及能访问交易所行情的网络。请先停掉正在运行的 `bot web`：它的 MCP 占用 8001 端口，机器人的仪表盘也用这个端口。

## 1. 创建工作区

```sh
bot init --datadir ~/banbot-paper
```

新工作区以模拟盘运行内置的 `examples:ma_cross` 策略，品种为 ETH。`init` 创建仪表盘登录用户 `ban`，密码随机生成并**只打印一次**：请保存好，登录和审批都要用它。`config.local.yml` 里只保存它的 bcrypt 哈希。修改密码：把该文件的 `api_server.users[].pwd_hash` 设为 `htpasswd -nBC 12 ban` 输出中冒号后的内容，或删掉 `pwd_hash`、改用不少于 12 个字符的 `pwd`。

## 2. 配置访问权限

```sh
bot mcp setup --datadir ~/banbot-paper --pairs ETH --client claude-code
bot mcp setup --datadir ~/banbot-paper --pairs ETH --client claude-code --apply
```

第一条命令只打印将要做的改动，以及改完后 AI 客户端能做什么；`--apply` 才写入 `config.local.yml`，并保留原文件备份。它开启仪表盘 API、MCP 与审批，并为所有配对密钥（`agent:*`）添加一条审批规则：

- 只限你指定的品种，以及该账户正在运行的策略；
- 只允许开仓（`force_enter`）和平仓（`close_order`）；加 `--exit-only` 则只允许平仓；
- 记单笔本金为 S：每次开仓最多 S、平仓最多 2S，每小时分别最多 3S 和 6S，每小时 6 次申请，同时 1 笔；
- 不授予任何脚本权限。

重复运行不会再改任何内容。账户已有规则时保持原样，除非加 `--replace-rule`。真实账户（`env: prod`）默认拒绝，需要加 `--allow-real`，并且你已自行设置 `api_server.mcp.allow_real_account`。

账户任一管理员使用弱密码时，`--apply` 同样被拒绝，打印的方案标为 `BLOCKED`：弱密码指 `123`、空、与用户名相同或少于 12 个字符（`pwd_hash` 无法检查长度）。提示中会给出要修改的配置键。只有 `api_server.bind_ip` 为回环地址的模拟盘机器人可以用 `--allow-weak-password` 放行。`bot mcp status` 把弱密码报为警告；当仪表盘监听本机之外的地址，或在非模拟账户上使用 `--expect trade` 时报为错误。

## 3. 启动机器人并配对客户端

```sh
bot trade --datadir ~/banbot-paper
```

打开 `http://127.0.0.1:8001`，登录后选择**连接 AI**，级别选 `trade`，生成连接码，然后在另一个终端运行：

```sh
bot mcp connect <code> --client claude-code --from http://127.0.0.1:8001 --apply
```

重启 AI 客户端。`trade` 级密钥有效期 8 小时，过期后重新配对。

## 4. 检查，然后提问

```sh
bot mcp status --datadir ~/banbot-paper --expect trade --url http://127.0.0.1:8001
```

它列出每个 AI 身份可以申请的操作、品种与限额，以及发现的全部问题；期望的级别做不到时以退出码 2 结束。`--json` 输出同样内容的数据。

现在可以对 AI 说，例如：「在 ETH/USDT:USDT 上开一笔模拟多单」。AI 提交申请后，请**在 2 分钟内**到 `http://127.0.0.1:8001/dash/approvals` 输入仪表盘密码批准。模拟盘申请与真实账户一样发送 `approval_notify` 消息（文本以 `[dry run]` 开头），但只经已配置的[通知渠道](../guide/notifications.md)送达。新工作区没有任何渠道，请保持该页面打开。

AI 客户端和通知里会带上这条申请的链接。在把 `api_server.mcp.gateway_link.dashboard_url` 设为你打开仪表盘所用的地址（本页即 `http://127.0.0.1:8001`；网关连接本身可以不启用）之前，链接是相对路径；缺少时 `bot mcp status` 会给出警告。

更多内容见[用 AI 操作 Banbot](./ai_operate.md)和 [MCP 接入指南](./mcp.md)。
