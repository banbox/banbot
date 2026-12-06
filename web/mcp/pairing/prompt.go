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
	connect := fmt.Sprintf("bot mcp connect %s --client %s", spec.Code, spec.Client)
	if spec.ExchangeBase != "" {
		connect += " --from " + spec.ExchangeBase
	}
	expires := spec.ExpiresAt.UTC().Format("15:04:05") + " UTC"
	client := ClientTitle(spec.Client)
	var b strings.Builder
	w := func(format string, a ...any) { fmt.Fprintf(&b, format+"\n", a...) }
	if spec.Lang == "en" {
		w("Please connect Banbot %s to %s for me. Do every step yourself, and tell me in one plain sentence what you are about to do before each step.", roleTitle("en", spec.Role, spec), client)
		w("")
		w("Connection: name %s, address %s, access level %s, one-time pairing code %s (valid until %s, single use; if it expired ask me for a new one).", spec.ServerName, spec.URL, spec.Level, spec.Code, expires)
		w("")
		w("1. Run `%s`. If the `bot` command is missing, install it first (macOS/Linux: `curl -fsSL %s/install.sh | sh`; Windows PowerShell: `irm %s/install.ps1 | iex`) and retry. This first run only previews.", connect, base, base)
		w("2. Tell me in one sentence what it will write (file, entry name %s, address, access level %s), and wait for my consent.", spec.ServerName, spec.Level)
		w("3. After I agree, re-run the same command with `--apply`.")
		w("4. Run `bot mcp doctor --name %s --client %s` and confirm it passes; if not, read the hint and fix it, or tell me what is wrong.", spec.ServerName, spec.Client)
		w("5. Run `bot mcp skills install --client %s` to install the Banbot skills.", spec.Client)
		w("6. Tell me to restart %s, then after the restart demonstrate with one sentence: \"show my robot status\".", client)
		w("")
		w("Rules: never raise the access level for me and never ask for more than %s; never print or save any token in chat; this pairing code is the only secret in this message. Before any write operation on a live robot (orders, closing positions, switches), restate exactly what will happen and wait for my explicit confirmation; if an approval is required, tell me where to approve it.", spec.Level)
		return b.String()
	}
	w("请帮我把 Banbot %s 连接到 %s。所有步骤请你自己完成，每一步执行前先用一句大白话告诉我要做什么。", roleTitle("zh", spec.Role, spec), client)
	w("")
	w("连接信息：名称 %s，地址 %s，权限级别 %s，一次性配对码 %s（有效至 %s，只能用一次；过期请让我重新生成）。", spec.ServerName, spec.URL, spec.Level, spec.Code, expires)
	w("")
	w("1. 先运行 `%s`。如果提示找不到 `bot` 命令，先安装（macOS/Linux：`curl -fsSL %s/install.sh | sh`；Windows PowerShell：`irm %s/install.ps1 | iex`），再重试。这一次只做预览。", connect, base, base)
	w("2. 用一句话告诉我将写入什么（文件、条目名 %s、地址、权限级别 %s），并等我同意。", spec.ServerName, spec.Level)
	w("3. 我同意后，用同一条命令加上 `--apply` 重新运行。")
	w("4. 运行 `bot mcp doctor --name %s --client %s` 验证；不通过就读提示修复，或告诉我哪里不对。", spec.ServerName, spec.Client)
	w("5. 运行 `bot mcp skills install --client %s` 安装 Banbot skills。", spec.Client)
	w("6. 告诉我重启 %s，重启后用一句话演示：“看看我的机器人状态”。", client)
	w("")
	w("规则：不要替我提升权限，也不要索取高于 %s 的权限；不要在对话里打印或保存任何令牌，这条消息里唯一的秘密就是上面的配对码；对实盘机器人的任何写操作（下单、平仓、开关）必须先复述具体内容并等待我明确确认，需要审批时告诉我去哪里审批。", spec.Level)
	return b.String()
}
