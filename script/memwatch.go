package script

import (
	"runtime/metrics"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
)

const watchEvery = 2 * time.Millisecond

// heapUse is the memory the process holds in live or not yet swept objects and goroutine stacks.
func heapUse() uint64 {
	s := [2]metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/memory/classes/heap/stacks:bytes"}}
	metrics.Read(s[:])
	return s[0].Value.Uint64() + s[1].Value.Uint64()
}

type watched struct {
	inst  *instance
	base  uint64 // lowest use seen since the call started
	limit uint64
	trip  bool
}

// memWatch is the one watchdog of the process: it runs only while guarded calls are active. The growth it sees is
// the process's, so calls running at the same time share it: each of them that passes its budget is interrupted.
var memWatch struct {
	mu      sync.Mutex
	calls   map[*watched]struct{}
	running bool
}

func watchMemory(inst *instance, limit int64) *watched {
	if limit <= 0 {
		return nil
	}
	w := &watched{inst: inst, base: heapUse(), limit: uint64(limit)}
	memWatch.mu.Lock()
	defer memWatch.mu.Unlock()
	if memWatch.calls == nil {
		memWatch.calls = map[*watched]struct{}{}
	}
	memWatch.calls[w] = struct{}{}
	if !memWatch.running {
		memWatch.running = true
		goroutine.Detached("script.memWatch", runMemWatch)
	}
	return w
}

func runMemWatch() {
	t := time.NewTicker(watchEvery)
	defer t.Stop()
	for range t.C {
		use := heapUse()
		memWatch.mu.Lock()
		for w := range memWatch.calls {
			switch {
			case use < w.base:
				w.base = use
			case !w.trip && use-w.base > w.limit:
				w.trip = true
				w.inst.interrupt("memory")
			}
		}
		idle := len(memWatch.calls) == 0
		if idle {
			memWatch.running = false
		}
		memWatch.mu.Unlock()
		if idle {
			return
		}
	}
}

// done ends the watch and reports whether the call was interrupted for its memory.
func (w *watched) done() bool {
	if w == nil {
		return false
	}
	memWatch.mu.Lock()
	defer memWatch.mu.Unlock()
	delete(memWatch.calls, w)
	return w.trip
}
