package cliui

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"github.com/banbox/banbot/core"
)

// ProgressSchemaVersion is the schema_version of the JSON-lines progress events.
const ProgressSchemaVersion = 1

// ProgressEvent is one JSON line of `--progress-format json`. Done and Total count in StepTotal units
// (per-mille of the whole run), Pct is Done/Total in [0, 1].
type ProgressEvent struct {
	SchemaVersion int     `json:"schema_version"`
	TS            int64   `json:"ts"` // wall clock, Unix milliseconds
	Phase         string  `json:"phase"`
	Done          int64   `json:"done"`
	Total         int64   `json:"total"`
	Pct           float64 `json:"pct"`
	Message       string  `json:"message"`
}

// minProgressGap is the shortest wall-clock gap between two lines of one sink; the final line (rate 1) is
// always written.
const minProgressGap = 200 * time.Millisecond

// NewProgressSink builds the trigger a StagedPrg reports to (AddTrigger). Text mode writes `<prefix>: <rate>`
// lines; JSON mode writes one ProgressEvent per line. now is the wall clock (time.Now).
func NewProgressSink(w io.Writer, jsonLines bool, prefix string, now func() time.Time) FnTaskPrg {
	var mu sync.Mutex
	var last time.Time
	return func(phase string, rate float64) {
		mu.Lock()
		defer mu.Unlock()
		cur := now()
		if cur.Sub(last) < minProgressGap && rate < 1 {
			return
		}
		last = cur
		if !jsonLines {
			_, _ = fmt.Fprintf(w, "%s: %v\n", prefix, rate)
			return
		}
		done := int64(math.Round(rate * core.StepTotal))
		raw, err := json.Marshal(ProgressEvent{
			SchemaVersion: ProgressSchemaVersion, TS: cur.UnixMilli(), Phase: phase, Done: done, Total: core.StepTotal,
			Pct: rate, Message: fmt.Sprintf("%s %.1f%%", phase, rate*100),
		})
		if err == nil {
			_, _ = w.Write(append(raw, '\n'))
		}
	}
}
