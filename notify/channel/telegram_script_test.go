package channel

import (
	"context"
	"errors"
	"github.com/banbox/banbot/notify"
	"strings"
	"testing"

	"github.com/go-telegram/bot/models"
)

type scriptProviderStub struct {
	items    []ScriptStatusItem
	disabled []string
	err      error
}

func (s *scriptProviderStub) ListScripts(string) []ScriptStatusItem { return s.items }
func (s *scriptProviderStub) DisableScript(account, id, actor string) error {
	s.disabled = append(s.disabled, account+"/"+id+"/"+actor)
	return s.err
}

func scriptMsg(chat int64, text string) *models.Update {
	return &models.Update{Message: &models.Message{Text: text, From: &models.User{ID: chat}, Chat: models.Chat{ID: chat}}}
}

func TestTelegramScriptsCommandListsStateAndEscapes(t *testing.T) {
	tg := newTelegramTestInstance(42)
	tg.setupUpdateHandlers()
	stub := &scriptProviderStub{items: []ScriptStatusItem{
		{ID: "rsi<b>", Hash: "0123456789abcdef", Version: 2, Pairs: []string{"BTC/USDT"}, TimeFrames: []string{"4h"},
			Runs: 5, Failures: 1, LastRunMS: 1700000000000, LastOK: false, LastErr: "boom <x>", HasTrade: true,
			CanTrade: false, TradeNote: "real account", Blocked: 2},
	}}
	tg.session = NewSession(nil, nil)
	tg.session.SetScripts(stub)

	if handler := tg.findUpdateHandler(scriptMsg(42, "/scripts")); handler == nil {
		t.Fatal("/scripts is not routed")
	}
	if handler := tg.findUpdateHandler(scriptMsg(42, "/script_off x")); handler == nil {
		t.Fatal("/script_off is not routed")
	}
	text := tg.scriptsText("default")
	for _, want := range []string{"rsi&lt;b&gt;", "v2", "01234567", "BTC/USDT", "fail 1", "boom &lt;x&gt;", "intents blocked", "real account", "Web 或 MCP"} {
		if !strings.Contains(text, want) {
			t.Fatalf("missing %q in:\n%s", want, text)
		}
	}
	if strings.Contains(text, "<b>") && !strings.Contains(text, "<b>Scripts</b>") {
		t.Fatal("script text must be escaped")
	}
}

func TestTelegramScriptOffAndAuthorization(t *testing.T) {
	tg := newTelegramTestInstance(42)
	stub := &scriptProviderStub{}
	tg.session = NewSession(nil, nil)
	tg.session.SetScripts(stub)

	tg.handleScriptOffCommand(context.Background(), nil, scriptMsg(7, "/script_off a")) // not the owner
	if len(stub.disabled) != 0 {
		t.Fatal("unauthorized chat disabled a script")
	}
	tg.handleScriptOffCommand(context.Background(), nil, scriptMsg(42, "/script_off"))
	if len(stub.disabled) != 0 {
		t.Fatal("missing id must not call the provider")
	}
	tg.handleScriptOffCommand(context.Background(), nil, scriptMsg(42, "/script_off a"))
	if len(stub.disabled) != 1 || stub.disabled[0] != "default/a/telegram:42" {
		t.Fatalf("disabled=%v", stub.disabled)
	}
	stub.err = errors.New("script is not enabled")
	tg.handleScriptOffCommand(context.Background(), nil, scriptMsg(42, "/script_off a"))
	if len(tg.chanSend) != 3 {
		t.Fatalf("expected replies for usage, ok and error, got %d", len(tg.chanSend))
	}
	<-tg.chanSend
	<-tg.chanSend
	if msg := <-tg.chanSend; !strings.Contains(msg.Text, "not enabled") {
		t.Fatalf("error reply=%q", msg.Text)
	}
}

func TestDefaultScriptNotifyTemplate(t *testing.T) {
	tpl, ok := DefaultWebhook(MsgTypeScriptNotify)
	if !ok || !strings.Contains(tpl["content"], "{script}") {
		t.Fatalf("template=%v", tpl)
	}
	if _, ok := DefaultWebhook("entry"); ok {
		t.Fatal("only script_notify has a built-in template")
	}
}

type captureHook struct {
	msgType string
	payload map[string]string
}

func (c *captureHook) GetName() string             { return "capture" }
func (c *captureHook) IsDisable() bool             { return false }
func (c *captureHook) Start(context.Context) error { return nil }
func (c *captureHook) Close(context.Context) error { return nil }
func (c *captureHook) Send(msgType, account string, payload map[string]string) bool {
	c.msgType, c.payload = msgType, payload
	return true
}

func TestSessionSendsScriptNotifyWithBuiltInTemplate(t *testing.T) {
	session := NewSession(nil, nil)
	hook := &captureHook{}
	session.channels, session.started = []Channel{hook}, true
	sendMsgForTest(session, map[string]interface{}{
		"type": MsgTypeScriptNotify, "account": "acc", "script": "rsi", "version": 3, "hash": "abcd1234",
		"symbol": "BTC/USDT", "timeframe": "4h", "level": "warn", "text": "oversold", "extra": "\n(+2 suppressed)",
	})
	got := hook.payload["content"]
	for _, want := range []string{"script rsi v3 abcd1234", "BTC/USDT 4h warn", "oversold", "(+2 suppressed)", "/acc"} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in %q", want, got)
		}
	}
	if hook.msgType != MsgTypeScriptNotify {
		t.Fatalf("type=%s", hook.msgType)
	}
	sendMsgForTest(session, map[string]interface{}{"type": "unknown_type"})
	if hook.msgType != MsgTypeScriptNotify {
		t.Fatal("types without a template must not be sent")
	}
}

func sendMsgForTest(s *Session, msg map[string]interface{}) {
	_ = s.Notify(context.Background(), notify.FromMap(msg))
}
