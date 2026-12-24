package channel

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/notify"
)

// The direction words of an order message follow the bot's language; other languages and unset ones keep the raw words.
func TestRenderWordsOrderActionByLanguage(t *testing.T) {
	for _, c := range []struct{ lang, action, want string }{
		{"zh-CN", "Open Long", "做多开仓"},
		{"zh-CN", "Close Short", "做空平仓"},
		{"en-US", "Close Long", "Close Long"},
		{"", "Open Short", "Open Short"},
		{"zh-CN", "set_params", "set_params"},
	} {
		s := &Session{config: &config.Config{ShowLangCode: c.lang,
			Webhook: map[string]map[string]string{MsgTypeEntry: {"content": "{action}"}}}}
		payload, ok := s.render(notify.Message{Type: MsgTypeEntry, Fields: map[string]any{"action": c.action}})
		if !ok || payload["content"] != c.want {
			t.Errorf("%q %q: %v %v, want %q", c.lang, c.action, ok, payload, c.want)
		}
	}
}
