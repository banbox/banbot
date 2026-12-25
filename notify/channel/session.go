package channel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/publictext"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/notify/mail"
	"github.com/banbox/banbot/pkg/textx"
	"github.com/banbox/banexg/log"
)

var errNoSession = errors.New("rpc: telegram channel has no session")

// Session is the only notify.Notifier implementation: it owns the channels of
// one runtime, renders messages (webhook template -> payload) and fans them
// out. Runtime services used by bot commands (orders, wallets, scripts, clock)
// are bound on the session.
type Session struct {
	Core     *core.State
	Clock    *btime.ClockState
	dataDir  string
	messages map[string]string
	config   *config.Config
	location *time.Location
	accounts map[string]*config.AccountConfig
	mu       sync.RWMutex
	channels []Channel
	started  bool
	closed   bool
	stopOnce sync.Once
	stopDone chan struct{}
	Orders   OrderManagerInterface
	Wallets  WalletInfoProvider
	// Directory is the process-wide account directory shared by the sessions of one process (nil for a session
	// that serves only its own account). Bot commands of the inbound owner act through it.
	Directory *Directory
	scripts   ScriptCommandProvider
}

var (
	_ notify.Notifier     = (*Session)(nil)
	_ notify.ScriptBinder = (*Session)(nil)
)

func NewSession(snapshot *config.Spec, accounts map[string]*config.AccountConfig) *Session {
	cfg := &config.Config{}
	if snapshot != nil && snapshot.View() != nil {
		cfg = snapshot.View()
	}
	session := &Session{config: cfg, accounts: maps.Clone(accounts), stopDone: make(chan struct{})}
	if snapshot != nil {
		session.location = snapshot.Location()
		session.dataDir = snapshot.DataDir()
		if contents, err := readLangFileFrom(session.dataDir, cfg.ShowLangCode, "messages.json"); err == nil {
			_ = json.Unmarshal([]byte(contents), &session.messages)
		}
	}
	return session
}

func (s *Session) displayLocation() *time.Location {
	if s != nil && s.location != nil {
		return s.location
	}
	return btime.DisplayLocation()
}

// mailer is the SMTP sender of the session's mail configuration.
func (s *Session) mailer() Mailer {
	cfg := s.config.Mail
	if cfg == nil || !cfg.Enable {
		return func(string, string, string) error { return fmt.Errorf("runtime SMTP is not configured") }
	}
	sender := mail.NewMailSender(cfg.Host, cfg.Port, cfg.Username, cfg.Password)
	return func(subject, body, recipient string) error {
		return sender.SendMail(cfg.Username, []string{recipient}, subject, body, nil, false)
	}
}

// Start builds the configured channels and starts delivery. It is idempotent
// and a no-op after Stop; Notify starts the session lazily.
func (s *Session) Start(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.closed {
		return nil
	}
	channels, err := buildChannels(Deps{Session: s, Mailer: s.mailer()}, s.config, s.accounts)
	if err != nil {
		return err
	}
	for i, channel := range channels {
		if startErr := channel.Start(ctx); startErr != nil {
			closeChannels(channels[:i+1])
			return startErr
		}
	}
	s.channels, s.started = channels, true
	return nil
}

// SetScripts binds (nil unbinds) the script provider of the bot command table.
func (s *Session) SetScripts(p ScriptCommandProvider) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.scripts = p
	s.mu.Unlock()
}

// ScriptProvider is the script provider currently bound on the session (nil when none is).
func (s *Session) ScriptProvider() ScriptCommandProvider { return s.scriptProvider() }

func (s *Session) scriptProvider() ScriptCommandProvider {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.scripts
}

// Notify renders msg with the webhook template of its type and queues it on
// every channel. It never blocks on delivery.
func (s *Session) Notify(ctx context.Context, msg notify.Message) error {
	if s == nil {
		return nil
	}
	if err := s.Start(ctx); err != nil {
		return err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return notify.ErrClosed
	}
	if len(s.channels) == 0 {
		return nil
	}
	msg.Fields = publictext.Map(msg.Fields)
	payload, ok := s.render(msg)
	if !ok {
		log.Error(fmt.Sprintf("webhook for %v not found!", msg.Type))
		return nil
	}
	for _, channel := range s.channels {
		channel.Send(msg.Type, msg.Account, payload)
	}
	return nil
}

// orderActionZh are the direction words of orders.NewOrderMessage in Chinese.
var orderActionZh = map[string]string{"Open Long": "做多开仓", "Open Short": "做空开仓", "Close Long": "做多平仓", "Close Short": "做空平仓"}

// render is the single template -> payload implementation.
func (s *Session) render(msg notify.Message) (map[string]string, bool) {
	values := msg.Values()
	name := s.config.Name
	if msg.Account != "" {
		name += "/" + msg.Account
	}
	if s.config.Env == core.RunEnvTest {
		// a testnet robot never reads like a production one in a chat window
		name += " [" + config.TestnetMarker + "]"
	}
	values["name"] = name
	// order messages carry the direction in English; a Chinese-language bot reads it in Chinese
	if action, ok := values["action"].(string); ok && strings.HasPrefix(strings.ToLower(s.config.ShowLangCode), "zh") {
		if zh, known := orderActionZh[action]; known {
			values["action"] = zh
		}
	}
	template := s.config.Webhook[msg.Type]
	if template == nil {
		template, _ = DefaultWebhook(msg.Type)
	}
	if template == nil {
		return nil, false
	}
	payload := make(map[string]string, len(template))
	for key, format := range template {
		payload[key] = textx.FormatWithMap(format, values)
	}
	return payload, true
}

// Stop closes admission and signals every channel without waiting for
// callbacks already running in them.
func (s *Session) Stop() {
	if s == nil {
		return
	}
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		channels := append([]Channel(nil), s.channels...)
		s.mu.Unlock()
		cancelled, cancel := context.WithCancel(context.Background())
		cancel()
		for _, channel := range channels {
			_ = channel.Close(cancelled)
		}
		close(s.stopDone)
	})
}

// Join stops the session and waits for every channel worker.
func (s *Session) Join() {
	if s == nil {
		return
	}
	s.Stop()
	<-s.stopDone
	s.mu.RLock()
	channels := append([]Channel(nil), s.channels...)
	s.mu.RUnlock()
	for _, channel := range channels {
		_ = channel.Close(context.Background())
	}
}

func (s *Session) Close() { s.Join() }
