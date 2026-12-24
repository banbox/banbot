package script

import (
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/dlclark/regexp2/v2"
)

// Memory and time bounds of script calls.
//
// goja has no heap limit, so memory is bounded as far as the host can: a watchdog interrupts a call whose process
// heap growth passes the budget, the natives that could recurse or explode (JSON) are wrapped, and everything the
// host reads back (state, kv, output, effects) is capped. What stays unbounded is one single native operation: the
// interrupt takes effect between instructions only, and a call that does not return is abandoned (its goroutine
// keeps running until the operation ends). A host that runs untrusted scripts inside a process it cannot lose
// should evaluate them in a child process (package script/sandbox).
const (
	// MemoryLimitEnv overrides the per-call heap budget, in MiB (0 turns the watchdog off).
	MemoryLimitEnv = "BanScriptMaxHeapMB"

	defaultHeapBytes = 256 << 20
	// MaxStateBytes is the largest ctx.state a rule may keep, encoded as JSON.
	MaxStateBytes = 64 << 10
	// maxEffectFieldBytes caps the fields of one notice and the arguments of one intent, encoded as JSON.
	maxEffectFieldBytes = 16 << 10
	// abandonGrace is how long past its budget a call may take to come back before the host gives up on it.
	abandonGrace = time.Second
	// regexMatchTimeout bounds one search of the backtracking regexp engine (lookaheads, backreferences).
	regexMatchTimeout = 500 * time.Millisecond
)

var heapBytes atomic.Int64

func init() {
	heapBytes.Store(defaultHeapBytes)
	if v, err := strconv.ParseInt(os.Getenv(MemoryLimitEnv), 10, 64); err == nil && v >= 0 {
		heapBytes.Store(v << 20)
	}
	// goja compiles backtracking patterns with regexp2, whose default has no time limit at all.
	regexp2.DefaultMatchTimeout = regexMatchTimeout
}

// SetHeapLimit sets the heap growth one call may cause before it is interrupted (0: no watchdog).
func SetHeapLimit(bytes int64) { heapBytes.Store(max(bytes, 0)) }

// HeapLimit is the current per-call heap budget.
func HeapLimit() int64 { return heapBytes.Load() }

// guardedSlot reports whether calls of the slot run under the watchdog and can be abandoned. The strategy, entry
// filter and portfolio slots are the owner's own code on the per-bar path of backtests and stay direct calls.
func guardedSlot(s Slot) bool {
	return s == SlotSignal || s == SlotResearch || s == SlotUI || s == SlotFilter
}
