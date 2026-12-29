---
title: "初始化新项目"
---

如果您已通过[runbanbot](https://github.com/banbox/runbanbot)配置并启动了banbot，无需再查看此页面进行项目初始化。

如果您已通过[快速开始](quick_local.md)完成安装并启动banbot，也无需再查看此页面。

本页面仅针对本地安装golang，且打算从零初始化新策略项目的专家。

## 初始化新项目

如您确定创建一个空白的策略项目，可打开终端，输入以下命令：
```shell
# mystrats是项目名称，可随意更换
mkdir mystrats
cd mystrats
go mod init mystrats
go get github.com/banbox/banbot
```
您无需下载banbot的源代码，而只需创建一个用于管理交易策略的项目，通过`go get`添加banbot依赖，您即可享受banbot带来的全部便利。

首先我们创建一个`ma`文件夹，存放均线类策略，在`ma`中创建`demo.go`文件，实现我们的第一个简单的均线交叉买卖策略：
```go
package ma

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

func init() {
	// 注册策略到banbot中，后续在配置文件中使用ma:demo即可引用此策略
	// `init`函数是go中的特殊函数，会在当前包被导入时立刻执行
	strat.AddStratGroup("ma", map[string]strat.FuncMakeStrat{
		"demo": Demo,
	})
}

func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 100,
		},
		Handlers: strat.Handlers{
			OnData: func(s *strat.StratJob, event *strat.DataEvent) {
				if !event.IsMain() {
					return
				}
				e := s.Env
				ma5 := ta.SMA(e.Close, 5)
				ma20 := ta.SMA(e.Close, 20)
				maCrx := ta.Cross(ma5, ma20)

				if maCrx == 1 {
					s.Enter(strat.Long, strat.Tag("open"))
				} else if maCrx == -1 {
					s.Exit(strat.Tag("exit"))
				}
			},
		},
	}
}
```
然后在项目根目录下创建一个`main.go`文件，写入以下代码，即完成了入口启动文件配置
```go
package main

import (
	"github.com/banbox/banbot/cli"
	_ "mystrats/ma"
)

func main() {
	cli.RunCmd()
}
```

:::tip[风格提示]
为保持各类策略的可维护性，我们建议将相似策略放在同一个`go package`包中，不建议在`main.go`中直接实现策略。具体目录结构请参考[示例策略项目](https://github.com/banbox/banstrats)

在进行回测时，banbot会自动备份此次回测的策略源代码，方便追溯不同版本策略的效果。
:::

## 编译与运行

当前源码要求 Go 1.26.0，并声明 Go 1.26.8 工具链。完成文件后执行：

```shell
go mod tidy
go build -o bot
./bot init --datadir /path/to/bandata
```

生成的 `config.local.yml` 不需要任何环境变量：`init` 和之后的 `backtest` 等命令都可直接运行。实盘用的交易所凭据块（`accounts.user1.prod`，值为 `${BNB_API_KEY}`、`${BNB_API_SECRET}`）以注释形式附在文件末尾；做实盘时取消注释并在启动前导出这两个变量，变量未设置时实盘命令会以 `env_var_missing` 拒绝启动（见[凭据与环境变量](./configuration.md#凭据与环境变量)）。

新工作区默认是模拟盘（`env: dry_run`），示例策略取自执行 `init` 的可执行文件：注册了 `ma:demo` 时用它，否则用内置的 `examples:ma_cross`。同时创建仪表盘登录用户 `ban`，随机密码只打印一次，`config.local.yml` 只保存其 bcrypt 哈希（`api_server.users`）。将生成的 `config.local.yml` 中 `run_policy` 设置为 `name: ma:demo`、`engine: time_series` 和 `run_timeframes: [15m]`，并配置钱包、品种与回测时间范围，再执行 `./bot backtest --datadir /path/to/bandata`。Windows 使用 `go build -o bot.exe` 编译，并在 PowerShell 中将 `./bot` 替换为 `.\bot.exe`。

`OnData` 统一接收主周期、辅助周期和自定义序列事件；此示例仅处理主周期。只想处理主周期时也可改用 `OnBar`。`Enter`/`Exit`将请求入队，由订单管理器处理；返回成功不代表已成交。更多订阅与错误处理见[自定义策略](./strat_custom.md)。

## 可选的 Agent 脚手架

编译后执行 `./bot mcp scaffold --project-dir . --apply`。它会补齐含验证命令的 `AGENTS.md` 和使用占位路径的只读 stdio 示例 `.mcp.json.example`，保留已有普通文件。开发 Web 的「新建策略」也提供此选项。安装和验证见 [MCP 接入指南](../advanced/mcp.md)。`bot web` 默认已在 `127.0.0.1:8001/api/mcp` 提供开发端 MCP。
