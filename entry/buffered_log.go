package entry

import (
	"sync"
	"time"

	"go.uber.org/zap/zapcore"
)

const (
	bufferedLogChunk = 4096                   // at most one pipe-atomic write per chunk
	bufferedLogDelay = 100 * time.Millisecond // longest a log line waits before it is written
)

// bufferedLogSyncer batches many small log lines into few writes of at most bufferedLogChunk bytes. Lines keep
// their order and are never dropped or split; a pending batch is written when the chunk fills, after
// bufferedLogDelay, on Sync (zap syncs on error levels and the entry logger on close) and on Close. Backtests that
// log tens of thousands of warnings otherwise spend a quarter of their CPU in one write syscall per line per sink.
type bufferedLogSyncer struct {
	mu     sync.Mutex
	out    zapcore.WriteSyncer
	buf    []byte
	timer  *time.Timer
	closed bool
}

func newBufferedLogSyncer(out zapcore.WriteSyncer) *bufferedLogSyncer {
	return &bufferedLogSyncer{out: out, buf: make([]byte, 0, bufferedLogChunk)}
}

func (b *bufferedLogSyncer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return b.out.Write(p)
	}
	if len(b.buf)+len(p) > bufferedLogChunk {
		b.flushLocked()
	}
	if len(p) >= bufferedLogChunk {
		return b.out.Write(p)
	}
	b.buf = append(b.buf, p...)
	if b.timer == nil {
		b.timer = time.AfterFunc(bufferedLogDelay, b.timedFlush)
	}
	return len(p), nil
}

func (b *bufferedLogSyncer) timedFlush() {
	b.mu.Lock()
	b.flushLocked()
	b.mu.Unlock()
}

func (b *bufferedLogSyncer) flushLocked() {
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	if len(b.buf) > 0 {
		_, _ = b.out.Write(b.buf)
		b.buf = b.buf[:0]
	}
}

func (b *bufferedLogSyncer) Sync() error {
	b.mu.Lock()
	b.flushLocked()
	b.mu.Unlock()
	return b.out.Sync()
}

// Close flushes and turns later writes into direct writes.
func (b *bufferedLogSyncer) Close() {
	b.mu.Lock()
	b.flushLocked()
	b.closed = true
	b.mu.Unlock()
}
