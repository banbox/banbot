---
name: banbot-connect
description: "Connect an AI client to Banbot research, live or fleet servers, run doctor, update or uninstall."
metadata:
  version: "0.3.0"
---

<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->

Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm).

# Banbot 连接与排障

目标：让用户的 AI 客户端连上 Banbot。先说结论（“我来帮你连，需要你做 2 件事”），再给步骤。

1. 问清两件事，用大白话问：用什么 AI 软件（Claude Code、Claude Desktop、Codex、Cursor，其它的说“不确定”也行）；想连哪种机器人（只做研究回测 → 研究端；看实盘/模拟盘 → 实盘端；管理多个机器人 → 多机器人网关）。
2. 推荐路径：在 Web UI（研究）或实盘 dashboard（实盘）点“连接 AI”，复制那一句话发给我，我按它完成配置。该页面会生成短期有效的配对码，使用后立即失效；失效就让用户回页面重新复制一次。
3. 配置落点与命名：研究端 `banbot-research`，实盘端 `banbot-live-<名称>`，多机器人 `banbot-fleet`。可以同时挂多个，名字不要改，`banbot-router` 靠名字分流。
4. 命令行方式（页面入口不可用时）。Claude Code 可装插件（技能加只读研究端工具）：`claude plugin install banbot --marketplace banbox/banbot`；路径选项可留空，由 `bot mcp` 自动探测。Claude Code、Codex 一条命令写入配置并装技能：在策略项目目录执行 `./bot mcp install --client claude-code --skills --apply`（Codex 把客户端换成 `codex`）。其它情况先预览再应用：`./bot mcp install --client claude-code --datadir <研究数据目录>` 只预览，确认后加 `--apply` 才写入；不带 `--datadir` 时用 `BanDataDir`，不带 `--project-dir` 时只认 `BanStratDir`、当前目录或程序所在目录里的策略项目，认不出会报错并说明怎么补。上述本机（stdio）写法的 `--client` 只支持 `claude-code`、`claude-desktop`、`codex`、`cursor`，或 `auto` 自动识别；`vscode`、`gemini`、`windsurf` 和 `generic` 走配对（`./bot mcp connect <配对码>`）或带 `--url`/`--role` 的 HTTP 条目。卸载用 `--uninstall --apply`。命令里的 `--apply`、`--uninstall` 会改用户的配置文件，先告诉用户“将修改哪个文件”，得到同意再执行。
5. 写完配置后一定告诉用户：必须重启（或重新加载）AI 客户端，工具才会出现。重启后再做 `banbot-onboarding` 第 4 步验证。
6. 权限分三档：只读（read）、操作（operate）、交易（trade）。研究端 `install` 生成的 stdio 条目默认只读；不带令牌直连本机 `bot web` 的客户端可提交研究任务，并默认能编辑策略源码（`--mcp-write=false` 关闭编辑）；研究端令牌最高到操作档。实盘端默认只读。不要替用户提高档位或编辑令牌权限；要提高就告诉用户去哪里改、会有什么后果，由用户自己决定。
7. 排障先跑体检：`./bot mcp doctor --datadir <研究数据目录>`（与安装用同样的参数）。它检查可执行文件、数据目录、握手、工具权限和策略注册。常见现象交给 `banbot-troubleshoot`。
8. 更新：升级 Banbot 后重新编译，重新执行一次 install（相同参数会自动跳过）或让用户重新复制“连接 AI”的一句话；Claude Code 插件升级后重启即可。卸载：`install --uninstall --apply`，只删除 Banbot 自己管理的那一条，不动用户别的配置。
9. 安全：令牌、密码、配对码只用于配置，不回显、不写日志、不放进报告。远程网关必须经过 HTTPS 代理，告诉用户不要把本机端口直接暴露到公网。
