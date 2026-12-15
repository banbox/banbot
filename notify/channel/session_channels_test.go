package channel

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/notify"
)

func emailSessionConfig() *config.Config {
	return &config.Config{
		Name: "isolated",
		RPCChannels: map[string]map[string]interface{}{
			"mail": {"type": "email", "touser": "test@example.com"},
		},
		Webhook: map[string]map[string]string{
			MsgTypeStatus: {"content": "hello {name}"},
		},
	}
}

func TestSessionRendersTemplateWithOwnedConfigSnapshot(t *testing.T) {
	cfg := emailSessionConfig()
	session := NewSession(config.NewSpec(cfg), nil)
	t.Cleanup(session.Close)
	sent := make(chan string, 1)
	session.mu.Lock()
	channels, err := buildChannels(Deps{Session: session, Mailer: func(subject, body, to string) error {
		sent <- body
		return nil
	}}, session.config, nil)
	session.mu.Unlock()
	if err != nil || len(channels) != 1 {
		t.Fatalf("channels=%d err=%v", len(channels), err)
	}
	for _, channel := range channels {
		if err := channel.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	session.mu.Lock()
	session.channels, session.started = channels, true
	session.mu.Unlock()
	// Mutating the caller's config after the snapshot must not change the
	// session's name or templates.
	cfg.Name = "mutated"
	cfg.Webhook[MsgTypeStatus]["content"] = "changed"
	if err := session.Notify(context.Background(), notify.Message{Type: MsgTypeStatus}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-sent:
		if got == "" || got[:len("hello isolated")] != "hello isolated" {
			t.Fatalf("sent body = %q, want isolated snapshot", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("channel did not receive the message")
	}
}

func TestSessionNotifyAfterCloseReportsClosed(t *testing.T) {
	session := NewSession(config.NewSpec(&config.Config{}), nil)
	session.Close()
	if err := session.Notify(context.Background(), notify.Message{Type: MsgTypeStatus}); !errors.Is(err, notify.ErrClosed) {
		t.Fatalf("Notify after Close = %v, want ErrClosed", err)
	}
	if err := (*Session)(nil).Notify(context.Background(), notify.Message{}); err != nil {
		t.Fatalf("nil session must drop messages, got %v", err)
	}
}

func TestChannelRegistryBuildsByTypeAndRejectsUnknown(t *testing.T) {
	cfg := &config.Config{RPCChannels: map[string]map[string]interface{}{
		"a": {"type": "mail", "touser": "a@example.com"},
		"b": {"type": "email", "touser": "b@example.com"},
	}}
	channels, err := buildChannels(Deps{}, cfg, nil)
	if err != nil || len(channels) != 2 {
		t.Fatalf("channels=%d err=%v", len(channels), err)
	}
	closeChannels(channels)
	cfg.RPCChannels = map[string]map[string]interface{}{"x": {"type": "nope"}}
	if _, err := buildChannels(Deps{}, cfg, nil); err == nil {
		t.Fatal("unknown channel type must fail")
	}
	// A factory panic (missing required field) is reported as a config error.
	cfg.RPCChannels = map[string]map[string]interface{}{"m": {"type": "email"}}
	if _, err := buildChannels(Deps{}, cfg, nil); err == nil {
		t.Fatal("email without touser must fail")
	}
}

func TestSessionTemplateSelectionAndDefaults(t *testing.T) {
	session := NewSession(config.NewSpec(&config.Config{Name: "bot"}), nil)
	payload, ok := session.render(notify.Message{Type: MsgTypeApprovalNotify, Account: "acc",
		Fields: map[string]any{"event": "e", "text": "t"}})
	if !ok || payload["content"] != "bot/acc [approval e]\nt" {
		t.Fatalf("default template payload = %v ok=%v", payload, ok)
	}
	if _, ok := session.render(notify.Message{Type: "unknown"}); ok {
		t.Fatal("unknown type without template must not render")
	}
}

// A testnet robot's notifications name the environment, a production or paper robot's do not.
func TestSessionNotificationsMarkTheTestnet(t *testing.T) {
	msg := notify.Message{Type: MsgTypeApprovalNotify, Account: "acc", Fields: map[string]any{"event": "e", "text": "t"}}
	for env, want := range map[string]string{
		core.RunEnvTest:   "bot/acc [TESTNET] [approval e]\nt",
		core.RunEnvProd:   "bot/acc [approval e]\nt",
		core.RunEnvDryRun: "bot/acc [approval e]\nt",
	} {
		session := NewSession(config.NewSpec(&config.Config{Name: "bot", Env: env}), nil)
		payload, ok := session.render(msg)
		if !ok || payload["content"] != want {
			t.Fatalf("env %s: payload %q ok=%v, want %q", env, payload["content"], ok, want)
		}
	}
}
