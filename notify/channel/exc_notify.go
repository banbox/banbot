package channel

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
	"go.uber.org/zap/buffer"
	"go.uber.org/zap/zapcore"
)

const (
	keyIntv = int64(60000) // Repeat message sending interval, unit: seconds 重复消息发送间隔，单位：秒
)

func newExcNotify() *ExcNotify {
	level := zap.NewAtomicLevel()
	_ = level.UnmarshalText([]byte("ERROR"))
	encoder := log.NewTextEncoder(log.NewEncoderConfig(), false, false)
	return &ExcNotify{
		LevelEnabler: level,
		enc: &ExcEncoder{
			TextEncoder: encoder.(*log.TextEncoder),
		},
	}
}

// NewExcNotifyWithSession creates an exception core whose aggregation state
// and delivery target belong to one runtime notification session. Log entries reach the core through the
// ctx-less zapcore.Core.Write, so delivery runs under ctx, the session owner's lifecycle ctx.
func NewExcNotifyWithSession(ctx context.Context, session *Session) *ExcNotify {
	if session == nil {
		return NewExcNotifyWithSender(nil)
	}
	return NewExcNotifyWithSender(func(msg map[string]interface{}) {
		if err := session.Notify(ctx, notify.FromMap(msg)); err != nil && !errors.Is(err, notify.ErrClosed) {
			log.Error("send exception notification: " + err.Error())
		}
	}, session.displayLocation())
}

func newExcNotifyWithSender(sender func(map[string]interface{})) *ExcNotify {
	notify := newExcNotify()
	notify.scoped = &scopedExceptionState{
		entries: make(map[string]*scopedExceptionEntry),
		sender:  sender,
	}
	return notify
}

type ExcNotify struct {
	zapcore.LevelEnabler
	enc    *ExcEncoder
	scoped *scopedExceptionState
}

type scopedExceptionState struct {
	mu      sync.Mutex
	entries map[string]*scopedExceptionEntry
	sender  func(map[string]interface{})
}

type scopedExceptionEntry struct {
	num     int
	content string
	nextMS  int64
	timer   *time.Timer
}

type ExcEncoder struct {
	*log.TextEncoder
	location *time.Location
}

func (h *ExcNotify) With(fields []zapcore.Field) zapcore.Core {
	clone := h.clone()
	clone.enc.addFields(fields)
	return clone
}

func (h *ExcNotify) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if h.Enabled(ent.Level) {
		return ce.AddCore(ent, h)
	}
	return ce
}

func (h *ExcNotify) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	callerStr := ent.Caller.TrimmedPath()
	buf, err := h.enc.EncodeEntry(ent, fields)
	if err != nil {
		return err
	}
	content := buf.String()
	// ExcEncoder uses zap's pooled buffers. EncodeEntry returns ownership to
	// the core, so release it after copying the content into the aggregator.
	// Keeping the buffer alive here leaks one pooled buffer for every error log.
	buf.Free()
	h.scoped.add(callerStr, content)
	return nil
}

func (h *ExcNotify) Sync() error {
	return nil
}

func (h *ExcNotify) clone() *ExcNotify {
	return &ExcNotify{
		LevelEnabler: h.LevelEnabler,
		enc:          h.enc.Clone(),
		scoped:       h.scoped,
	}
}

func (s *scopedExceptionState) add(key, content string) {
	if s == nil || s.sender == nil {
		return
	}
	nowMS := time.Now().UnixMilli()
	s.mu.Lock()
	if s.entries == nil {
		s.entries = make(map[string]*scopedExceptionEntry)
	}
	entry := s.entries[key]
	if entry == nil {
		entry = &scopedExceptionEntry{}
		s.entries[key] = entry
	}
	first := entry.nextMS == 0
	entry.num++
	entry.content = content
	if first {
		entry.nextMS = nowMS + keyIntv
	}
	if entry.timer == nil {
		delay := time.Second
		if !first {
			remaining := entry.nextMS - nowMS
			if remaining > 0 {
				delay = time.Duration(remaining) * time.Millisecond
			} else {
				entry.nextMS = nowMS + keyIntv
			}
		}
		entry.timer = time.AfterFunc(delay, func() { s.flush(key) })
	}
	s.mu.Unlock()
}

func (s *scopedExceptionState) flush(key string) {
	s.mu.Lock()
	entry := s.entries[key]
	if entry == nil {
		s.mu.Unlock()
		return
	}
	nowMS := time.Now().UnixMilli()
	num, content := entry.num, entry.content
	entry.num = 0
	entry.content = ""
	entry.timer = nil
	if nowMS >= entry.nextMS {
		if num == 0 {
			// The interval timer fired with no new errors. The caller location
			// no longer needs throttling state and can be reclaimed.
			delete(s.entries, key)
			s.mu.Unlock()
			return
		}
		// Errors arrived during the previous interval. Send the aggregate and
		// begin a fresh interval for this caller.
		entry.nextMS = nowMS + keyIntv
	}
	// Keep a timer alive until the throttle interval ends. Without this
	// cleanup timer a one-off caller location would remain in the map forever.
	remaining := entry.nextMS - nowMS
	if remaining <= 0 {
		remaining = keyIntv
	}
	entry.timer = time.AfterFunc(time.Duration(remaining)*time.Millisecond, func() { s.flush(key) })
	s.mu.Unlock()
	if num > 0 && s.sender != nil {
		s.sender(map[string]interface{}{
			"type":   MsgTypeException,
			"status": fmt.Sprintf("num:%d, %s\n%s", num, key, content),
		})
	}
}

func (e *ExcEncoder) EncodeEntry(ent zapcore.Entry, fields []zapcore.Field) (*buffer.Buffer, error) {
	final := e.Clone()
	location := e.location
	if location == nil {
		location = btime.DisplayLocation()
	}
	final.AppendString(ent.Time.In(location).Format("2006/01/02 15:04"))
	final.Buf.AppendByte(' ')
	final.AppendString(ent.Message)
	if e.Buf.Len() > 0 {
		final.Buf.AppendByte(' ')
		final.Buf.Write(e.Buf.Bytes())
	}
	final.addFields(fields)
	ret := final.Buf
	final.Reset()
	return ret, nil
}

func (e *ExcEncoder) Clone() *ExcEncoder {
	encoder := e.TextEncoder.Clone()
	return &ExcEncoder{
		TextEncoder: encoder.(*log.TextEncoder),
		location:    e.location,
	}
}

func (e *ExcEncoder) addFields(fields []zapcore.Field) {
	for _, f := range fields {
		if f.Type == zapcore.ErrorType {
			e.Buf.AppendByte(' ')
			err := f.Interface.(error)
			var err2 *errs.Error
			if errors.As(err, &err2) {
				e.AddString(f.Key, err2.Short())
			} else {
				e.AddString(f.Key, err.Error())
			}
			continue
		}
		f.AddTo(e)
	}
}
