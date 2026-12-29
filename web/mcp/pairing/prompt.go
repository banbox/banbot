package pairing

import (
	"fmt"
	"strings"
	"time"
)

// PromptSpec describes the one-sentence prompt a person pastes into an Agent.
// Only the short-lived pairing code is embedded, never a long-lived token.
type PromptSpec struct {
	Lang       string // "zh" or "en" (default "zh")
	Role       Audience
	ServerName string // entry name, e.g. banbot-live-main
	URL        string // MCP endpoint
	Code       string // pairing code as returned by NewCode
	Client     string // canonical client identifier
	Level      Level
	ExpiresAt  time.Time
	Node       string
	Account    string
	// ExchangeBase is the HTTP base where /api/connect/exchange lives. When
	// empty the code is redeemed against URL's origin by `bot mcp connect`.
	ExchangeBase string
	// InstallURL is the base URL of install.sh/install.ps1.
	InstallURL string
}

// promptTokenEnv is the variable a prompt has the client reference when the token must not be written to its config.
const promptTokenEnv = "BANBOT_MCP_TOKEN"

// DefaultInstallURL hosts the one-line installers.
const DefaultInstallURL = "https://raw.githubusercontent.com/banbox/banbot/main/scripts/install"

// ClientTitle is the human-readable client name.
func ClientTitle(client string) string {
	switch client {
	case ClientClaudeCode:
		return "Claude Code"
	case ClientCodex:
		return "Codex"
	case ClientCursor:
		return "Cursor"
	case ClientClaudeDesktop:
		return "Claude Desktop"
	case ClientVSCode:
		return "VS Code"
	case ClientGeminiCLI:
		return "Gemini CLI"
	case ClientWindsurf:
		return "Windsurf"
	}
	return "MCP"
}

func roleTitle(lang string, role Audience, spec PromptSpec) string {
	zh := lang != "en"
	switch role {
	case AudienceLive:
		if zh {
			return "实盘机器人" + nameSuffix(spec, zh)
		}
		return "live trading robot" + nameSuffix(spec, zh)
	case AudienceFleet:
		if zh {
			return "多机器人网关"
		}
		return "multi-robot gateway"
	}
	if zh {
		return "研究端（回测与数据）"
	}
	return "research workspace (backtests and data)"
}

func nameSuffix(spec PromptSpec, zh bool) string {
	switch {
	case spec.Account != "":
		if zh {
			return "（账户 " + spec.Account + "）"
		}
		return " (account " + spec.Account + ")"
	case spec.Node != "":
		if zh {
			return "（节点 " + spec.Node + "）"
		}
		return " (node " + spec.Node + ")"
	}
	return ""
}

// BuildPrompt renders the paste-ready prompt. It is deterministic so it can be
// snapshot-tested.
func BuildPrompt(spec PromptSpec) string {
	if spec.Client == "" {
		spec.Client = ClientGeneric
	}
	base := strings.TrimRight(spec.InstallURL, "/")
	if base == "" {
		base = DefaultInstallURL
	}
	// generic writes no configuration file and has no skills folder.
	generic := spec.Client == ClientGeneric
	connect := fmt.Sprintf("bot mcp connect %s --client %s --apply", spec.Code, spec.Client)
	if !generic {
		connect += " --skills"
	}
	// skills are installed only for the clients with a verified skills folder
	skills := spec.Client == ClientClaudeCode || spec.Client == ClientCodex
	// A Chinese prompt states the language, so the skills do not depend on the client machine's locale.
	if skills && spec.Lang != "en" {
		connect += " --lang cn"
	}
	if generic || spec.Client == ClientVSCode {
		connect += " --token-env " + promptTokenEnv
	}
	doctor := "bot mcp doctor --name " + spec.ServerName
	if !generic {
		doctor += " --client " + spec.Client
	}
	if spec.ExchangeBase != "" {
		connect += " --from " + spec.ExchangeBase
	}
	expires := spec.ExpiresAt.UTC().Format("15:04:05") + " UTC"
	client := ClientTitle(spec.Client)
	var b strings.Builder
	w := func(format string, a ...any) { fmt.Fprintf(&b, format+"\n", a...) }
	if spec.Lang == "en" {
		w("Please connect Banbot %s to %s for me. Do every step yourself in one go, without asking me to confirm anything along the way; only report the result at the end.", roleTitle("en", spec.Role, spec), client)
		w("")
		w("Connection: name %s, address %s, access level %s, one-time pairing code %s (valid until %s, single use; if it expired ask me for a new one).", spec.ServerName, spec.URL, spec.Level, spec.Code, expires)
		w("")
		steps := "writes the configuration and runs the connection check"
		switch {
		case skills:
			steps = "writes the configuration, installs the Banbot skills and runs the connection check"
		case generic:
			steps = "saves the token, prints a configuration snippet and runs the connection check"
		}
		w("1. Run `%s`. It redeems the code, %s. If the `bot` command is missing, install it first (macOS/Linux: `curl -fsSL %s/install.sh | sh`; Windows PowerShell: `irm %s/install.ps1 | iex`) and retry.", connect, steps, base, base)
		if spec.Client == ClientVSCode {
			w("VS Code keeps MCP servers in the project's .vscode/mcp.json, so the token is not written there: after step 1, set %s (from the token file the command names, without printing it) in the environment VS Code starts from. Never add --force.", promptTokenEnv)
		}
		if generic {
			w("The command prints a configuration snippet that reads %s and how to set it: add the snippet to your own MCP configuration yourself.", promptTokenEnv)
		}
		w("2. Run `%s` and confirm it passes; if not, read the hint and fix it, or tell me what is wrong.", doctor)
		example, write := "show my recent backtests", "operation that deletes or overwrites data, or starts or stops a deployment"
		if spec.Role != AudienceResearch {
			write = "write operation on a live robot (orders, closing positions, switches)"
			example = "show my robot status"
		}
		if spec.Role == AudienceFleet {
			example = "show the status of all my robots"
		}
		w("3. Tell me to restart %s, then after the restart demonstrate with one sentence: \"%s\".", client, example)
		w("")
		w("Rules: never raise the access level for me and never ask for more than %s; never print or save any token in chat; this pairing code is the only secret in this message. Before any %s, restate exactly what will happen and wait for my explicit confirmation; if an approval is required, tell me where to approve it.", spec.Level, write)
		return b.String()
	}
	w("请帮我把 Banbot %s 连接到 %s。所有步骤请你一次性自己完成，中途不要让我确认任何事，最后只汇报结果。", roleTitle("zh", spec.Role, spec), client)
	w("")
	w("连接信息：名称 %s，地址 %s，权限级别 %s，一次性配对码 %s（有效至 %s，只能用一次；过期请让我重新生成）。", spec.ServerName, spec.URL, spec.Level, spec.Code, expires)
	w("")
	steps := "写入配置并自检"
	switch {
	case skills:
		steps = "写入配置、安装 Banbot skills 并自检"
	case generic:
		steps = "保存令牌、打印配置片段并自检"
	}
	w("1. 运行 `%s`。它会兑换配对码、%s。如果提示找不到 `bot` 命令，先安装（macOS/Linux：`curl -fsSL %s/install.sh | sh`；Windows PowerShell：`irm %s/install.ps1 | iex`），再重试。", connect, steps, base, base)
	if skills {
		w("如果提示不认识 --lang 参数，说明 `bot` 版本较旧：请先升级后重试，升级不了就去掉 --lang cn。")
	}
	if spec.Client == ClientVSCode {
		w("VS Code 的 MCP 配置在项目的 .vscode/mcp.json 里，所以令牌不会写进去：第 1 步之后，从命令提示的令牌文件（不要打印内容）设置环境变量 %s，并确保 VS Code 启动时能读到。不要添加 --force。", promptTokenEnv)
	}
	if generic {
		w("命令会打印一段读取环境变量 %s 的配置片段和设置方法：请你自己把片段加入 MCP 配置。", promptTokenEnv)
	}
	w("2. 运行 `%s` 验证；不通过就读提示修复，或告诉我哪里不对。", doctor)
	example, write := "看看我最近的回测", "任何删除或覆盖数据、启停部署的操作"
	if spec.Role != AudienceResearch {
		write = "对实盘机器人的任何写操作（下单、平仓、开关）"
		example = "看看我的机器人状态"
	}
	if spec.Role == AudienceFleet {
		example = "看看所有机器人的状态"
	}
	if spec.Role == AudienceResearch {
		w("之后调用 get_skill 或 get_strategy_research_guide 时都传 lang: \"cn\"。")
	}
	w("3. 告诉我重启 %s，重启后用一句话演示：“%s”。", client, example)
	w("")
	w("规则：不要替我提升权限，也不要索取高于 %s 的权限；不要在对话里打印或保存任何令牌，这条消息里唯一的秘密就是上面的配对码；%s必须先复述具体内容并等待我明确确认，需要审批时告诉我去哪里审批。", spec.Level, write)
	return b.String()
}
