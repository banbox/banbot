package channel

import (
	"bytes"
	"context"
	"fmt"

	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/registry"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/pkg/sysx"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/go-viper/mapstructure/v2"
	"go.uber.org/zap"
)

type WebHook struct {
	webHookItem
	name       string
	wg         sync.WaitGroup
	stateMu    sync.RWMutex
	joinMu     sync.Mutex // serializes Join: msgArr is only touched by the consumer and the final discard
	owner      *rpcOwner
	msgArr     []map[string]string // 待发送列表
	retryNum   int                 // msgArr中已经尝试发送、无需再次计数的消息数
	retryCnt   int                 // 重试次数，发送成功时重置
	lastSentAt int64               // 上次发送时间戳
	doSendMsgs func([]map[string]string) []map[string]string
	Config     map[string]interface{}
	MsgTypes   map[string]bool
	Accounts   map[string]bool
	Queue      chan map[string]string
}

// rpcOwner closes admission before closing the queue and tracks every
// goroutine owned by one RPC channel instance.
type rpcOwner struct {
	mu          sync.Mutex
	closed      bool
	stop        chan struct{}
	closeOnce   sync.Once
	enqueueWait sync.WaitGroup
	taskDone    chan struct{}
	taskCount   int
}

func newRPCOwner() *rpcOwner {
	done := make(chan struct{})
	close(done)
	return &rpcOwner{
		stop:     make(chan struct{}),
		taskDone: done,
	}
}

func admitRPC[T any](o *rpcOwner, queue chan T, payload T, beforeSend func()) bool {
	if o == nil || queue == nil {
		return false
	}
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return false
	}
	if beforeSend != nil {
		beforeSend()
	}
	o.enqueueWait.Add(1)
	o.mu.Unlock()
	defer o.enqueueWait.Done()

	select {
	case queue <- payload:
		return true
	case <-o.stop:
		return false
	}
}

func (o *rpcOwner) startTask() bool {
	if o == nil {
		return true
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return false
	}
	if o.taskCount == 0 {
		o.taskDone = make(chan struct{})
	}
	o.taskCount++
	return true
}

func (o *rpcOwner) doneTask() {
	if o == nil {
		return
	}
	o.mu.Lock()
	if o.taskCount > 0 {
		o.taskCount--
		if o.taskCount == 0 {
			close(o.taskDone)
		}
	}
	o.mu.Unlock()
}

func (o *rpcOwner) isClosed() bool {
	if o == nil {
		return false
	}
	o.mu.Lock()
	closed := o.closed
	o.mu.Unlock()
	return closed
}

func (o *rpcOwner) stopQueue(queue chan map[string]string) {
	if o == nil {
		return
	}
	o.closeOnce.Do(func() {
		o.mu.Lock()
		o.closed = true
		close(o.stop)
		o.mu.Unlock()
		o.enqueueWait.Wait()
		if queue != nil {
			close(queue)
		}
	})
}

func (o *rpcOwner) join() {
	if o == nil {
		return
	}
	o.mu.Lock()
	done := o.taskDone
	o.mu.Unlock()
	<-done
}

// 这是rpc_channels中的通用参数
type webHookItem struct {
	MsgTypesRaw []string `mapstructure:"msg_types"`
	AccountsRaw []string `mapstructure:"accounts"`
	Keywords    []string `mapstructure:"keywords"`
	RetryDelay  int      `mapstructure:"retry_delay"`   // Retry interval 重试间隔
	MinIntvSecs int      `mapstructure:"min_intv_secs"` // 最小发送间隔(秒)
	Disable     bool     `mapstructure:"disable"`       // 是否禁用
	ChlType     string   `mapstructure:"type"`          // Channel Type 渠道类型
	Proxy       string   `mapstructure:"proxy"`         // 代理地址
}

// Message types (defined in package notify, re-exported for template configuration and tests).
const (
	MsgTypeStatus         = notify.MsgTypeStatus
	MsgTypeException      = notify.MsgTypeException
	MsgTypeStartUp        = notify.MsgTypeStartUp
	MsgTypeEntry          = notify.MsgTypeEntry
	MsgTypeExit           = notify.MsgTypeExit
	MsgTypeMarket         = notify.MsgTypeMarket
	MsgTypeScriptNotify   = notify.MsgTypeScriptNotify
	MsgTypeApprovalNotify = notify.MsgTypeApprovalNotify
)

// DefaultWebhook returns the built-in template of a message type that works
// without any `webhook` configuration (script_notify and approval_notify).
func DefaultWebhook(msgType string) (map[string]string, bool) {
	if msgType == MsgTypeScriptNotify {
		return map[string]string{
			"content": "{name} [script {script} v{version} {hash}]\n{symbol} {timeframe} {level}\n{text}{extra}",
		}, true
	}
	if msgType == MsgTypeApprovalNotify {
		return map[string]string{
			"content": "{name} [approval {event}]\n{text}",
		}, true
	}
	return nil, false
}

// clientMap caches one HTTP client per proxy setting for the process.
var clientMap = registry.New[string, *http.Client]("rpc.webhook-client")

// NewWebHook decodes one rpc_channels item; a malformed item returns an error.
func NewWebHook(name string, item map[string]interface{}) (*WebHook, error) {
	var cfg webHookItem
	err_ := mapstructure.Decode(item, &cfg)
	if err_ != nil {
		return nil, fmt.Errorf("rpc_channels.%v is invalid: %w", name, err_)
	}
	res := &WebHook{
		webHookItem: cfg,
		name:        name,
		owner:       newRPCOwner(),
		Config:      item,
		MsgTypes:    make(map[string]bool),
		Accounts:    make(map[string]bool),
		Queue:       make(chan map[string]string, 100),
	}
	if len(cfg.MsgTypesRaw) > 0 {
		for _, val := range cfg.MsgTypesRaw {
			res.MsgTypes[val] = true
		}
	}
	if len(cfg.AccountsRaw) > 0 {
		for _, val := range cfg.AccountsRaw {
			res.Accounts[val] = true
		}
	}
	return res, nil
}

func (h *WebHook) GetName() string {
	return fmt.Sprintf("%s:%s", h.ChlType, h.name)
}

func (h *WebHook) IsDisable() bool {
	h.stateMu.RLock()
	disabled := h.Disable
	h.stateMu.RUnlock()
	return disabled
}

func (h *WebHook) SetDisable(val bool) {
	h.stateMu.Lock()
	h.Disable = val
	h.stateMu.Unlock()
}

// Send queues payload for delivery (Channel).
func (h *WebHook) Send(msgType string, account string, payload map[string]string) bool {
	if h.IsDisable() {
		return false
	}
	if len(h.MsgTypes) > 0 {
		if _, ok := h.MsgTypes[msgType]; !ok {
			return false
		}
	}
	if account != "" && len(h.Accounts) > 0 {
		if _, ok := h.Accounts[account]; !ok {
			return false
		}
	}
	if content, ok := payload["content"]; ok && len(h.Keywords) > 0 {
		match := false
		for _, word := range h.Keywords {
			if strings.Contains(content, word) {
				match = true
				break
			}
		}
		if !match {
			return false
		}
	}
	added := false
	ok := admitRPC(h.lifecycleOwner(), h.Queue, payload, func() {
		h.wg.Add(1)
		added = true
	})
	if !ok && added {
		h.wg.Done()
	}
	return ok
}

// Start begins consuming the queue in the background (Channel).
func (h *WebHook) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	goroutine.Detached("rpc.WebHook.Start", func() { h.ConsumeForever() })
	return nil
}

// Close stops admission and waits for the workers, bounded by ctx (Channel).
func (h *WebHook) Close(ctx context.Context) error {
	h.Stop()
	return waitJoin(ctx, h.Join)
}

// waitJoin runs join and waits for it until ctx is done.
func waitJoin(ctx context.Context, join func()) error {
	done := make(chan struct{})
	goroutine.Detached("rpc.waitJoin", func() {
		join()
		close(done)
	})
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stop closes message admission and signals all owned workers without waiting
// for callbacks that are already running.
func (h *WebHook) Stop() {
	if h == nil {
		return
	}
	h.SetDisable(true)
	owner := h.lifecycleOwner()
	owner.stopQueue(h.Queue)
}

// Join waits for all workers admitted before Stop and discards any messages
// that were queued but could not be sent after shutdown.
func (h *WebHook) Join() {
	if h == nil {
		return
	}
	h.Stop()
	// Close(ctx) may run Join from several goroutines (a cancelled Close followed by a waiting one).
	h.joinMu.Lock()
	defer h.joinMu.Unlock()
	owner := h.lifecycleOwner()
	owner.join()
	h.discardPending()
}

func (h *WebHook) lifecycleOwner() *rpcOwner {
	if h == nil {
		return nil
	}
	h.stateMu.Lock()
	if h.owner == nil {
		h.owner = newRPCOwner()
	}
	owner := h.owner
	h.stateMu.Unlock()
	return owner
}

func (h *WebHook) ConsumeForever() {
	if h.IsDisable() {
		return
	}
	owner := h.lifecycleOwner()
	if owner != nil {
		if !owner.startTask() {
			return
		}
		defer owner.doneTask()
	}
	defer h.discardPending()
	name := h.GetName()
	log.Debug("start consume rpc for", zap.String("name", name))
	for {
		first, ok := <-h.Queue
		if !ok {
			break
		}
		h.msgArr = append(h.msgArr, first)
		h.doSend()
	}
}

func (h *WebHook) readCache() {
	for {
		select {
		case item, ok := <-h.Queue:
			if !ok {
				return
			}
			h.msgArr = append(h.msgArr, item)
		default:
			return
		}
	}
}

func (h *WebHook) doSend() {
	minGapSecs := h.MinIntvSecs
	if h.retryCnt > 0 {
		minGapSecs = max(minGapSecs, h.RetryDelay)
	}
	sleepMSecs := int64(minGapSecs)*1000 - (btime.UTCStamp() - h.lastSentAt)
	if sleepMSecs > 0 {
		timer := time.NewTimer(time.Duration(sleepMSecs) * time.Millisecond)
		select {
		case <-timer.C:
		case <-h.stopChan():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			h.discardPending()
			return
		}
	}
	if owner := h.lifecycleOwner(); owner != nil && owner.isClosed() {
		h.discardPending()
		return
	}
	h.readCache()
	beforeNum := len(h.msgArr)
	trackedNum := beforeNum - h.retryNum
	if trackedNum < 0 {
		trackedNum = 0
	}
	defer h.doneMessages(trackedNum)
	if h.doSendMsgs == nil {
		h.msgArr = nil
		h.retryNum = 0
		return
	}
	h.msgArr = h.doSendMsgs(h.msgArr)
	h.retryNum = len(h.msgArr)
	okNum := beforeNum - len(h.msgArr)
	if okNum > 0 {
		h.retryCnt = 0
		h.lastSentAt = btime.UTCStamp()
	} else {
		h.retryCnt += 1
	}
}

func (h *WebHook) stopChan() <-chan struct{} {
	owner := h.lifecycleOwner()
	if owner == nil {
		return nil
	}
	return owner.stop
}

func (h *WebHook) doneMessages(num int) {
	for i := 0; i < num; i++ {
		h.wg.Done()
	}
}

func (h *WebHook) discardPending() {
	trackedNum := len(h.msgArr) - h.retryNum
	if trackedNum < 0 {
		trackedNum = 0
	}
	h.msgArr = nil
	h.retryNum = 0
	h.doneMessages(trackedNum)
	for h.Queue != nil {
		select {
		case _, ok := <-h.Queue:
			if !ok {
				return
			}
			h.doneMessages(1)
		default:
			return
		}
	}
}

// createWebHookClient 为webhook创建支持代理的HTTP客户端
func createWebHookClient(proxyURL string) *http.Client {
	transport := &http.Transport{
		MaxIdleConns:        100,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
	}

	if proxyURL != "" {
		if proxy, err := url.Parse(proxyURL); err == nil {
			transport.Proxy = http.ProxyURL(proxy)
			log.Info("Using proxy for webhook", zap.String("proxy", proxyURL))
		} else {
			log.Warn("Invalid proxy URL for webhook", zap.String("proxy", proxyURL), zap.Error(err))
		}
	}

	return &http.Client{
		Transport: transport,
		Timeout:   30 * time.Second,
	}
}

func request(method, reqURL, body string) *banexg.HttpRes {
	client, req, err := prepareRequest(method, reqURL, body, "")
	if err != nil {
		return &banexg.HttpRes{Error: errs.New(core.ErrRunTime, err)}
	}
	return sysx.DoHttp(client, req)
}

func prepareRequest(method, reqURL, body, proxy string) (*http.Client, *http.Request, error) {
	// 根据proxy获取对应的client
	client, err := clientMap.GetOrCreate(proxy, func() *http.Client { return createWebHookClient(proxy) })
	if err != nil {
		return nil, nil, err
	}

	var reqBody io.Reader
	if body != "" {
		reqBody = bytes.NewBufferString(body)
	}
	req, err_ := http.NewRequest(method, reqURL, reqBody)
	if err_ != nil {
		return nil, nil, err_
	}
	return client, req, nil
}
