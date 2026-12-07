package entry

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

type recordSink struct {
	mu     sync.Mutex
	buf    bytes.Buffer
	writes int
	syncs  int
}

func (r *recordSink) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.writes++
	return r.buf.Write(p)
}

func (r *recordSink) Sync() error {
	r.mu.Lock()
	r.syncs++
	r.mu.Unlock()
	return nil
}

func (r *recordSink) snapshot() (string, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.String(), r.writes
}

func TestBufferedLogSyncerKeepsAllLinesInOrder(t *testing.T) {
	sink := &recordSink{}
	b := newBufferedLogSyncer(sink)
	var want strings.Builder
	for i := 0; i < 2000; i++ {
		line := fmt.Sprintf("line %d %s\n", i, strings.Repeat("x", i%300))
		if i == 1000 {
			line = strings.Repeat("y", 3*bufferedLogChunk) + "\n" // larger than a chunk: written whole
		}
		want.WriteString(line)
		if n, err := b.Write([]byte(line)); err != nil || n != len(line) {
			t.Fatalf("write %d: n=%d err=%v", i, n, err)
		}
	}
	if err := b.Sync(); err != nil {
		t.Fatal(err)
	}
	got, writes := sink.snapshot()
	if got != want.String() {
		t.Fatalf("output differs: got %d bytes want %d", len(got), want.Len())
	}
	if writes >= 2000/4 {
		t.Fatalf("lines were not batched: %d writes", writes)
	}
	b.Close()
	b.Write([]byte("after close\n"))
	if got, _ := sink.snapshot(); !strings.HasSuffix(got, "after close\n") {
		t.Fatal("write after Close must pass through")
	}
}

func TestBufferedLogSyncerFlushesByTimer(t *testing.T) {
	sink := &recordSink{}
	b := newBufferedLogSyncer(sink)
	b.Write([]byte("pending\n"))
	if got, _ := sink.snapshot(); got != "" {
		t.Fatalf("written too early: %q", got)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got, _ := sink.snapshot(); got == "pending\n" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("pending line was not flushed by the timer")
}
