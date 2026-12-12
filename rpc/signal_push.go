package rpc

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	utils2 "github.com/banbox/banbot/utils"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// Signal push: filled live order legs are sent to bansite over a dedicated
// BanConn so followers can copy them. Callers only enqueue (safe under the order
// managers' locks); one worker goroutine owns connecting, sending and
// re-sending. bansite upserts by (signal, local_id), so re-sending is idempotent.

const (
	// SignalOrderAction is the BanConn action bansite listens on.
	SignalOrderAction = "signalOrder"
	// DefaultSignalPushAddr is the bansite BanConn address.
	DefaultSignalPushAddr = "www.banbot.site:6788"

	signalQueueSize  = 1024
	signalRecentSize = 32
	signalRetryMin   = time.Second
	signalRetryMax   = 30 * time.Second
	signalReadyWait  = 10 * time.Second
)

// SignalOrderMsg mirrors bansite biz.SignalOrderMsg (JSON field names are the protocol).
type SignalOrderMsg struct {
	Secret       string  `json:"secret"`
	LocalID      string  `json:"local_id"`
	OrderID      string  `json:"order_id"`
	EntryLocalID string  `json:"entry_local_id"`
	Symbol       string  `json:"symbol"`
	Timeframe    string  `json:"timeframe"`
	Side         string  `json:"side"`
	IsShort      bool    `json:"is_short"`
	Leverage     float64 `json:"leverage"`
	MarginMode   string  `json:"margin_mode"` // "", cross or isolated; empty = unknown, followers must not set it
	Strategy     string  `json:"strategy"`
	Tag          string  `json:"tag"`
	MaxDelaySecs int32   `json:"max_delay_secs"`
	Price        float64 `json:"price"`
	Amount       float64 `json:"amount"`
	Filled       float64 `json:"filled"`
	Average      float64 `json:"average"`
	Cost         float64 `json:"cost"`
	Fee          float64 `json:"fee"`
	FeeAsset     string  `json:"fee_asset"`
	Status       int32   `json:"status"`
	TradedAt     int64   `json:"traded_at"`
}

// SignalTokenFetcher obtains the BanConn AES key for a connection name from
// bansite (/api/banconn/token); tests running a local bansite pass their own
// to StartSignalPushWith.
type SignalTokenFetcher func(proxy, name string) (string, *errs.Error)

// SignalPusher is the bounded, re-sending queue in front of one connection.
type SignalPusher struct {
	send   func(*SignalOrderMsg) error
	logger func() *zap.Logger

	mu      sync.Mutex
	queue   []*SignalOrderMsg
	recent  []*SignalOrderMsg // last successfully written, replayed after a reconnect
	dropped int
	size    int

	wake     chan struct{}
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	retryMin time.Duration
	retryMax time.Duration
	close    func()
}

// NewSignalPusher starts the worker. send must return an error while the
// connection is unavailable; the message then stays queued and is retried.
func NewSignalPusher(send func(*SignalOrderMsg) error, size int, logger func() *zap.Logger) *SignalPusher {
	return newSignalPusher(send, size, logger, signalRetryMin, signalRetryMax)
}

func newSignalPusher(send func(*SignalOrderMsg) error, size int, logger func() *zap.Logger, retryMin, retryMax time.Duration) *SignalPusher {
	if size <= 0 {
		size = signalQueueSize
	}
	p := &SignalPusher{send: send, logger: logger, size: size, retryMin: retryMin, retryMax: retryMax,
		wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
	go p.run()
	return p
}

func (p *SignalPusher) warn(msg string, fields ...zap.Field) {
	defer func() { _ = recover() }()
	if p.logger != nil {
		if l := p.logger(); l != nil {
			l.Warn(msg, fields...)
			return
		}
	}
	log.Warn(msg, fields...)
}

func (p *SignalPusher) notify() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Enqueue never blocks. A message with a local_id already queued replaces it
// (latest state wins); when the queue is full the oldest message is dropped.
func (p *SignalPusher) Enqueue(msg *SignalOrderMsg) bool {
	if p == nil || msg == nil {
		return false
	}
	select {
	case <-p.stop:
		return false
	default:
	}
	p.mu.Lock()
	p.enqueueLocked(msg)
	p.mu.Unlock()
	p.notify()
	return true
}

func (p *SignalPusher) enqueueLocked(msg *SignalOrderMsg) {
	for i, old := range p.queue {
		if old.LocalID == msg.LocalID {
			p.queue[i] = msg
			return
		}
	}
	if len(p.queue) >= p.size {
		p.queue = append(p.queue[:0], p.queue[1:]...)
		p.dropped++
		if p.dropped == 1 || p.dropped%100 == 0 {
			p.warn("signal push queue full, oldest dropped", zap.Int("dropped", p.dropped))
		}
	}
	p.queue = append(p.queue, msg)
}

// Pending returns the number of queued, unsent messages.
func (p *SignalPusher) Pending() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.queue)
}

// Replay re-queues the most recently written messages (ahead of the queued
// ones); called after a reconnect because the last writes may have been lost
// with the old connection. bansite ignores the duplicates.
func (p *SignalPusher) Replay() {
	p.mu.Lock()
	queued := make(map[string]bool, len(p.queue))
	for _, m := range p.queue {
		queued[m.LocalID] = true
	}
	var front []*SignalOrderMsg
	for _, m := range p.recent {
		if !queued[m.LocalID] {
			front = append(front, m)
		}
	}
	if len(front) > 0 {
		p.queue = append(front, p.queue...)
		if over := len(p.queue) - p.size; over > 0 {
			p.queue = p.queue[:p.size]
		}
	}
	p.recent = nil
	p.mu.Unlock()
	p.notify()
}

func (p *SignalPusher) head() *SignalOrderMsg {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.queue) == 0 {
		return nil
	}
	return p.queue[0]
}

func (p *SignalPusher) sent(msg *SignalOrderMsg) {
	p.mu.Lock()
	// the head may have been replaced (same local_id) while it was being written
	if len(p.queue) > 0 && p.queue[0] == msg {
		p.queue = p.queue[1:]
	}
	p.recent = append(p.recent, msg)
	if len(p.recent) > signalRecentSize {
		p.recent = p.recent[len(p.recent)-signalRecentSize:]
	}
	p.mu.Unlock()
}

func (p *SignalPusher) run() {
	defer close(p.done)
	delay := p.retryMin
	for {
		msg := p.head()
		if msg == nil {
			select {
			case <-p.stop:
				return
			case <-p.wake:
			}
			continue
		}
		err := p.safeSend(msg)
		if err == nil {
			p.sent(msg)
			delay = p.retryMin
			continue
		}
		p.warn("signal push send failed, will retry", zap.String("local_id", msg.LocalID),
			zap.Duration("retry_in", delay), zap.String("err", err.Error()))
		select {
		case <-p.stop:
			return
		case <-time.After(delay):
		}
		if delay *= 2; delay > p.retryMax {
			delay = p.retryMax
		}
	}
}

func (p *SignalPusher) safeSend(msg *SignalOrderMsg) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return p.send(msg)
}

// Stop ends the worker and closes the connection; queued messages are dropped.
func (p *SignalPusher) Stop() {
	if p == nil {
		return
	}
	p.stopOnce.Do(func() {
		close(p.stop)
		if p.close != nil {
			p.close()
		}
	})
}

// SignalPushName is the connection name registered with bansite for this bot.
func SignalPushName(botName string) string {
	return strings.TrimSpace(botName) + "_signal"
}

// SignalPushAddr returns the configured address or the default.
func SignalPushAddr(cfg *config.SignalPushConfig) string {
	if cfg != nil && strings.TrimSpace(cfg.Addr) != "" {
		return strings.TrimSpace(cfg.Addr)
	}
	return DefaultSignalPushAddr
}

// StartSignalPush creates the pusher bound to a dedicated ClientIO, which is
// dialed lazily by the worker (never by the order path). The signal secret is
// only carried inside the messages and is never logged.
func StartSignalPush(state *core.State, cfg *config.SignalPushConfig, botName, proxy string, logger func() *zap.Logger) *SignalPusher {
	return StartSignalPushWith(state, cfg, botName, proxy, logger, getSessionSecretForName)
}

// StartSignalPushWith is StartSignalPush with an explicit token fetcher.
func StartSignalPushWith(state *core.State, cfg *config.SignalPushConfig, botName, proxy string, logger func() *zap.Logger, fetchToken SignalTokenFetcher) *SignalPusher {
	addr := SignalPushAddr(cfg)
	name := SignalPushName(botName)
	var (
		mu     sync.Mutex
		client *utils2.ClientIO
		ready  atomic.Bool
		p      *SignalPusher
	)
	ready.Store(false)
	connect := func() (*utils2.ClientIO, error) {
		mu.Lock()
		defer mu.Unlock()
		if client != nil {
			return client, nil
		}
		aesKey, err := fetchToken(proxy, name)
		if err != nil {
			return nil, fmt.Errorf("get banconn token: %s", err.Short())
		}
		cli, err := newDashboardClientIO(&Session{Core: state}, addr, aesKey)
		if err != nil {
			return nil, fmt.Errorf("connect %s: %s", addr, err.Short())
		}
		sendInit := func() *errs.Error {
			return cli.WriteMsg(&utils2.IOMsg{Action: "init", Data: name, NoEncrypt: true})
		}
		// bansite answers init with getSecret once the key is set up; only then
		// are signal messages decodable on its side.
		cli.Listens["getSecret"] = func(msg *utils2.IOMsgRaw) {
			ready.Store(true)
			if p != nil {
				p.Replay()
			}
		}
		cli.ReInitConn = func() {
			ready.Store(false)
			key, err2 := fetchToken(proxy, name)
			if err2 != nil {
				log.Error("signal push: re-init failed, get banconn token fail", zap.String("err", err2.Short()))
				return
			}
			cli.SetAesKey(key)
			if err2 = sendInit(); err2 != nil {
				log.Error("signal push: re-init failed", zap.String("err", err2.Short()))
			}
		}
		go func() {
			if err2 := cli.RunForever(); err2 != nil {
				log.Warn("signal push: connection ended", zap.String("remote", addr), zap.String("err", err2.Short()))
			}
		}()
		if err = sendInit(); err != nil {
			_ = cli.Close()
			return nil, fmt.Errorf("send init: %s", err.Short())
		}
		client = cli
		return cli, nil
	}
	send := func(msg *SignalOrderMsg) error {
		cli, err := connect()
		if err != nil {
			return err
		}
		deadline := time.Now().Add(signalReadyWait)
		for !ready.Load() {
			if time.Now().After(deadline) {
				return fmt.Errorf("bansite did not acknowledge init")
			}
			select {
			case <-p.stop:
				return fmt.Errorf("stopped")
			case <-time.After(50 * time.Millisecond):
			}
		}
		if err2 := cli.WriteMsg(&utils2.IOMsg{Action: SignalOrderAction, Data: msg}); err2 != nil {
			return fmt.Errorf("write: %s", err2.Short())
		}
		return nil
	}
	p = NewSignalPusher(send, signalQueueSize, logger)
	p.close = func() {
		mu.Lock()
		cli := client
		mu.Unlock()
		if cli != nil {
			_ = cli.Close()
		}
	}
	return p
}
