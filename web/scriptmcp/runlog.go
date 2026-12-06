package scriptmcp

import (
	"sync"
	"time"
)

// RunRecord is one captured script run. Runtime runners (signal runner,
// strategy adapter) may Append their own records.
type RunRecord struct {
	ID         int64    `json:"id"`
	TimeMS     int64    `json:"time_ms"`
	Name       string   `json:"name"`
	Version    int      `json:"version,omitempty"`
	Hash       string   `json:"hash"`
	Slot       string   `json:"slot"`
	Origin     string   `json:"origin"` // script_run|runtime
	OK         bool     `json:"ok"`
	ErrorKind  string   `json:"error_kind,omitempty"`
	Error      string   `json:"error,omitempty"`
	DurationMS int64    `json:"duration_ms"`
	Output     string   `json:"output,omitempty"` // truncated JSON preview
	Logs       []string `json:"logs,omitempty"`
	Notices    int      `json:"notices,omitempty"`
	Intents    int      `json:"intents,omitempty"`
}

// RunLog is a bounded in-memory ring of recent runs.
type RunLog struct {
	mu   sync.Mutex
	cap  int
	next int64
	recs []RunRecord
}

func NewRunLog(capacity int) *RunLog {
	if capacity <= 0 {
		capacity = 500
	}
	return &RunLog{cap: capacity, next: 1}
}

// Append stores a record and assigns its ID and time when unset.
func (l *RunLog) Append(r RunRecord) RunRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	r.ID = l.next
	l.next++
	if r.TimeMS == 0 {
		r.TimeMS = time.Now().UnixMilli()
	}
	l.recs = append(l.recs, r)
	if len(l.recs) > l.cap {
		l.recs = append([]RunRecord(nil), l.recs[len(l.recs)-l.cap:]...)
	}
	return r
}

// Page returns records newest first with ID < before (0 = from the newest).
// next is the cursor for the following page, or 0 when exhausted.
func (l *RunLog) Page(name string, okOnly, failedOnly bool, before int64, limit int) (page []RunRecord, next int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if limit <= 0 {
		limit = 20
	}
	for i := len(l.recs) - 1; i >= 0; i-- {
		r := l.recs[i]
		if before > 0 && r.ID >= before || name != "" && r.Name != name || okOnly && !r.OK || failedOnly && r.OK {
			continue
		}
		if len(page) == limit {
			return page, page[len(page)-1].ID
		}
		page = append(page, r)
	}
	return page, 0
}
