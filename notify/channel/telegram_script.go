package channel

import (
	"context"
	"fmt"
	"html"
	"strings"
	"time"

	"github.com/banbox/banbot/notify"

	"github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"
)

// ScriptStatusItem and ScriptCommandProvider are the script port of the bot command table
// (defined in package notify; the live runtime binds the provider through Session.SetScripts).
type (
	ScriptStatusItem      = notify.ScriptStatusItem
	ScriptCommandProvider = notify.ScriptCommandProvider
)

func (t *Telegram) scripts() ScriptCommandProvider {
	if t.session == nil {
		return nil
	}
	if svc, ok := t.session.Directory.Lookup(t.activeAccountSnapshot()); ok {
		if svc.Scripts == nil {
			return nil
		}
		return svc.Scripts()
	}
	return t.session.scriptProvider()
}

func (t *Telegram) handleScriptsCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}
	t.sendResponse(update, t.scriptsText(t.activeAccountSnapshot()))
}

func (t *Telegram) handleScriptOffCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}
	parts := strings.Fields(update.Message.Text)
	if len(parts) < 2 {
		t.sendResponse(update, "用法 / Usage: <code>/script_off &lt;id&gt;</code>，用 <code>/scripts</code> 查看 id")
		return
	}
	if refusal := t.chosenAccountNeeded(); refusal != "" {
		t.sendResponse(update, refusal)
		return
	}
	provider := t.scripts()
	if provider == nil {
		t.sendResponse(update, "脚本运行器未启用 / script runner is not enabled")
		return
	}
	actor := "telegram"
	if update.Message.From != nil {
		actor = fmt.Sprintf("telegram:%d", update.Message.From.ID)
	}
	if err := provider.DisableScript(t.activeAccountSnapshot(), parts[1], actor); err != nil {
		t.sendResponse(update, "❌ "+html.EscapeString(err.Error()))
		return
	}
	t.sendResponse(update, fmt.Sprintf("✅ 已停用脚本 / disabled: <code>%s</code>", html.EscapeString(parts[1])))
}

func (t *Telegram) scriptsText(account string) string {
	provider := t.scripts()
	if provider == nil {
		return "脚本运行器未启用 / script runner is not enabled"
	}
	items := provider.ListScripts(account)
	if len(items) == 0 {
		return "暂无启用的脚本 / no enabled scripts"
	}
	loc := t.session.displayLocation()
	var b strings.Builder
	b.WriteString("📜 <b>Scripts</b>\n")
	for _, it := range items {
		hash := it.Hash
		if len(hash) > 8 {
			hash = hash[:8]
		}
		fmt.Fprintf(&b, "\n<code>%s</code> v%d (%s)\n", html.EscapeString(it.ID), it.Version, html.EscapeString(hash))
		trig := strings.Join(it.Pairs, ",") + " " + strings.Join(it.TimeFrames, ",")
		if it.Cron != "" {
			trig += " cron:" + it.Cron
		}
		fmt.Fprintf(&b, "  %s\n", html.EscapeString(strings.TrimSpace(trig)))
		last := "-"
		if it.LastRunMS > 0 {
			last = time.UnixMilli(it.LastRunMS).In(loc).Format("01-02 15:04:05")
		}
		status := "ok"
		if !it.LastOK && it.LastRunMS > 0 {
			status = "fail"
		}
		fmt.Fprintf(&b, "  runs %d, fail %d, notices %d, last %s %s\n", it.Runs, it.Failures, it.Notices, last, status)
		if it.LastErr != "" {
			fmt.Fprintf(&b, "  ⚠ %s\n", html.EscapeString(truncateRunes(it.LastErr, 120)))
		}
		if it.HasTrade {
			state := "intents blocked"
			if it.CanTrade {
				state = "intents enabled"
			}
			fmt.Fprintf(&b, "  trade: %s (sent %d, blocked %d)", state, it.Intents, it.Blocked)
			if it.TradeNote != "" {
				fmt.Fprintf(&b, " - %s", html.EscapeString(it.TradeNote))
			}
			b.WriteString("\n")
		}
	}
	b.WriteString("\n停用: <code>/script_off &lt;id&gt;</code>\n含交易能力的脚本启用/变更需在 Web 或 MCP 确认（Telegram 不能审批）。")
	return b.String()
}

func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "..."
}
