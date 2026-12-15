package channel

import (
	"context"
	"fmt"

	"strings"
	"sync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/pkg/banio"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
	"github.com/go-telegram/bot"
	"go.uber.org/zap"
)

// OrderInfo, OrderManagerInterface and WalletInfoProvider are the runtime ports of the
// bot commands (defined in package notify so the trading runtime can implement them).
type (
	OrderInfo             = notify.OrderInfo
	OrderManagerInterface = notify.OrderManagerInterface
	WalletInfoProvider    = notify.WalletInfoProvider
)

type Telegram struct {
	*WebHook
	session       *Session
	token         string
	chatId        int64
	secret        string
	bot           *bot.Bot
	dashboard     *banio.ClientIO
	ctx           context.Context
	cancel        context.CancelFunc
	chanSend      chan *bot.SendMessageParams
	handlers      []updateHandler
	mu            sync.RWMutex
	activeAccount string // 当前激活的账户
	// accountChosen is set once the operator named an account with /switch; until then, with several accounts
	// served, commands that change trading are refused.
	accountChosen bool
}

func (t *Telegram) activeAccountSnapshot() string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.activeAccount
}

func init() {
	RegisterChannel("telegram", func(deps Deps, name string, item map[string]interface{}) (Channel, error) {
		return newTelegram(name, item, deps.Session)
	})
}

// newTelegram builds the Telegram channel of one session: a custom bot when
// `token`/`chat_id` are configured, otherwise the official dashboard bot.
func newTelegram(name string, item map[string]interface{}, session *Session) (*Telegram, error) {
	hook, err0 := NewWebHook(name, item)
	if err0 != nil {
		return nil, err0
	}

	res := &Telegram{
		WebHook:  hook,
		session:  session,
		token:    utils.GetMapVal(item, "token", ""),
		secret:   utils.GetMapVal(item, "secret", ""),
		chanSend: make(chan *bot.SendMessageParams, 10),
	}
	if session != nil {
		for account := range session.accounts {
			res.activeAccount = account
			break
		}
	}
	if res.activeAccount == "" {
		res.activeAccount = config.DefAcc
	}
	if hook.IsDisable() {
		return res, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	res.ctx = ctx
	res.cancel = cancel
	res.doSendMsgs = makeDoSendMsgTelegram(res)
	res.setupUpdateHandlers()
	err := initCustomTgBot(res, name, item)
	if err != nil {
		if err.Code == errs.CodeParamRequired {
			err = initDashBot(res, name, item)
			if err != nil {
				log.Error("init telegram fail", zap.Error(err))
				return res, nil
			}
		} else {
			cancel()
			return nil, fmt.Errorf("rpc_channels.%s: %w", name, err)
		}
	}
	goroutine.Detached("rpc.newTelegram", func() { res.loopSend() })
	return res, nil
}

// Stop closes Telegram admission and signals its sender, bot listener, and
// owned dashboard connection without waiting for callbacks.
func (t *Telegram) Stop() {
	if t == nil {
		return
	}
	if t.cancel != nil {
		t.cancel()
	}

	ownedBot := t.currentDashboard()
	if t.WebHook != nil {
		t.WebHook.Stop()
	}
	if ownedBot != nil {
		if err := ownedBot.Stop(); err != nil {
			log.Warn("stop telegram dashboard client fail", zap.Error(err))
		}
	}
}

// Join waits for all Telegram workers and the dashboard connection owned by
// this instance. The stop phase is idempotently requested first so Join is
// safe for callers that only need completion.
func (t *Telegram) Join() {
	if t == nil {
		return
	}
	t.Stop()
	dashboard := t.currentDashboard()
	if dashboard != nil {
		dashboard.Join()
	}
	if t.WebHook != nil {
		t.WebHook.Join()
	}
}

// Close stops Telegram and waits for its sender, listener and dashboard
// connection, bounded by ctx (Channel).
func (t *Telegram) Close(ctx context.Context) error {
	t.Stop()
	return waitJoin(ctx, t.Join)
}

func (t *Telegram) loopSend() {
	var owner *rpcOwner
	if t.WebHook != nil {
		owner = t.lifecycleOwner()
	}
	if owner != nil {
		if !owner.startTask() {
			return
		}
		defer owner.doneTask()
	}
	defer func() {
		log.Info("loopSend for telegram exit")
	}()
	ctx := t.telegramContext()
	var stop <-chan struct{}
	if owner != nil {
		stop = owner.stop
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case msg, ok := <-t.chanSend:
			if !ok {
				return
			}
			if msg == nil {
				continue
			}
			err := t.send(msg)
			if err != nil {
				log.Error("send telegram msg fail", zap.Error(err))
			}
		}
	}
}

func (t *Telegram) telegramContext() context.Context {
	if t != nil && t.ctx != nil {
		return t.ctx
	}
	return context.Background()
}

func (t *Telegram) enqueueSend(msg *bot.SendMessageParams) bool {
	if t == nil || msg == nil || t.chanSend == nil {
		return false
	}
	if t.WebHook == nil {
		t.chanSend <- msg
		return true
	}
	return admitRPC(t.lifecycleOwner(), t.chanSend, msg, nil)
}

func (t *Telegram) send(msg *bot.SendMessageParams) error {
	if msg == nil {
		return nil
	}
	// Telegram消息长度限制
	if len(msg.Text) > maxTelegramMsgLen {
		msg.Text = msg.Text[:maxTelegramMsgLen-3] + "..."
	}
	log.Info("telegram sending message", zap.String("text", msg.Text), zap.Int64("chat_id", t.chatID()), zap.Bool("off", t.bot == nil))
	var err error
	if t.bot == nil {
		// 通过官方机器人发送
		telegramBot := t.currentDashboard()
		if telegramBot == nil {
			return fmt.Errorf("telegram dashboard client is unavailable")
		}
		err2 := telegramBot.WriteMsg(&banio.IOMsg{
			Action: "telegram",
			Data:   msg,
		})
		if err2 != nil {
			err = err2
		}
	} else {
		// 使用go-telegram/bot库发送消息
		_, err = t.bot.SendMessage(t.telegramContext(), msg)
	}
	return err
}

// makeDoSendMsgTelegram 返回批量Telegram消息发送函数，符合 WebHook.doSendMsgs 的签名要求
func makeDoSendMsgTelegram(t *Telegram) func([]map[string]string) []map[string]string {
	return func(msgList []map[string]string) []map[string]string {
		if t.bot == nil && t.currentDashboard() == nil {
			log.Debug("skip send telegram msg, no valid channel")
			return nil
		}
		var msgArr []string
		var charLen, offset int
		for i, msg := range msgList {
			content, _ := msg["content"]
			if content == "" {
				continue
			}
			if i > 0 && charLen+len(content) > maxTelegramMsgLen {
				break
			}
			msgArr = append(msgArr, content)
			charLen += len(content) + 7
			offset = i + 1
		}

		text := strings.Join(msgArr, "\n\n---\n\n")
		chatID := t.chatID()
		err := t.send(&bot.SendMessageParams{
			ChatID: chatID,
			Text:   text,
		})
		if err != nil {
			log.Error("telegram send msg fail", zap.String("text", text),
				zap.Int64("chat_id", chatID), zap.Error(err))
			return msgList
		}

		log.Debug("telegram send msg success", zap.Int("count", len(msgList)))
		if offset < len(msgList) {
			return msgList[offset:]
		}
		return nil
	}
}
