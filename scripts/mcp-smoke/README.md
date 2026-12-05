# 开发端 MCP 冒烟

## 离线客户端配置

在仓库根目录编译后运行。已有 Go 模块缓存时可在断网环境下编译和检查。

```sh
tmp="$(mktemp -d)"
GOPROXY=off go build -o "$tmp/banbot" .
GOPROXY=off go build -o "$tmp/mcp-smoke" ./scripts/mcp-smoke
"$tmp/mcp-smoke" --clients --bin "$tmp/banbot"
```

脚本通过 Banbot CLI 生成 Claude Code、Codex 和 Cursor 的默认只读配置及开启研究任务的配置，解析 JSON/TOML 后按输出的命令和参数启动 stdio。检查使用 Go MCP 客户端和独立的本地 fixture。fixture 复用开发端工具、调度器和 SQLite 任务存储，回测子进程仅等待取消。只读分支使用 fixture 的工具过滤。CI 在禁用网络的环境中运行检查，无需安装上述客户端、准备行情或启动数据库服务。

最后运行 `banbot mcp doctor`，验证它可通过 stdio 找到已注册的 fixture 策略。缺少 `--bin` 或可执行文件时输出 `SKIP`。CI 要求六种配置及 doctor 均输出 `PASS`。

## HTTP 回放 fixture

在 Banbot 仓库根目录运行。使用当前源码编译并包含所需策略的 Banbot，以及一份可独立回放的 YAML。fixture 的数据库需监听本机回环地址，且已准备回测时间窗所需的本地数据。配置交易所的 `market_snapshot` 和 `market_snapshot_sha256`。快照路径可以是绝对路径，也可以是相对于 YAML 所在目录的 `@markets.json`。

```sh
GOPROXY=off go run ./scripts/mcp-smoke \
  --bin /path/to/banbot --config /path/to/offline-replay.yml
```

脚本通过独立数据目录启动 `banbot web --mcp`，将校验过的市场快照复制进去，并设定 `bt_no_kline_download: true`。临时目录内的静态占位页使用当前源码的 UI 版本标记，跳过发布包下载。Web 与 MCP 均绑定回环地址。已有 Go 模块缓存、编译产物与本地回放数据时，可断网运行。数据库应为测试实例，使用配置里的连接设置。脚本会清理它启动的 Web 进程和任务临时目录。

MCP 客户端列出工具后提交回测，按任务 ID 查询，再取消排队中或运行中的任务，并复查已取消状态。请选用有足够数据、能够在查询与取消请求完成前保持可取消的回放窗口。缺少参数、可执行文件、快照或本地数据库连接时输出 `SKIP` 并以 0 退出。配置错误、工具失败或未确认取消时返回非零退出码。可用 `--verbose` 查看服务日志，或用 `--timeout` 延长默认 30 秒的检查期限。
