// Package botstatus keeps the conditions of this process that whoever runs it must be able to see even while its
// API is down or unreachable: entries paused, positions unmanaged, a data source or the order owner failing. The
// conditions are written to the JSON file named by BanBotStatusFile; without that variable they are only kept in
// memory.
package botstatus

import (
	"cmp"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// EnvFile names the status file.
const EnvFile = "BanBotStatusFile"

// Codes of the conditions.
const (
	LeaseExpired       = "lease_expired"       // new entries paused: the placement lease is not valid
	Superseded         = "lease_superseded"    // another process owns the bot: this one stopped trading
	PositionsUnmanaged = "positions_unmanaged" // the run ended (or cannot start) with open positions
	StartWaiting       = "start_waiting"       // the start waits for the venue
	HubDegraded        = "hub_degraded"        // the order owner or the venue keeps failing
	SourceDown         = "source_down"         // an optional data source is down and being retried
	StopEditFailed     = "stop_edit_failed"    // a stop or protection change was not applied
	StopsUnwatched     = "stops_unwatched"     // a stop was crossed while no data arrived: it did not fire
	RoundSkipped       = "round_skipped"       // a factor decision round was skipped and will not be replayed
)

// resolvedKept is how long a resolved condition stays in the file, so that a reader which was cut off still sees it.
const resolvedKept = 24 * time.Hour

// Condition is one entry of the status file. A code and key name at most one unresolved condition.
type Condition struct {
	Code       string `json:"code"`
	Key        string `json:"key,omitempty"`
	Message    string `json:"message,omitempty"`
	SinceMS    int64  `json:"since_ms"`
	UpdatedMS  int64  `json:"updated_ms"`
	ResolvedMS int64  `json:"resolved_ms,omitempty"`
}

type file struct {
	Conditions []Condition `json:"conditions"`
}

// Board is the set of conditions of one process.
type Board struct {
	mu    sync.Mutex
	path  string
	now   func() time.Time
	items []Condition
}

// New loads the board of path ("" keeps it in memory only). Conditions a previous process left open described that
// process and are resolved, except PositionsUnmanaged, which holds until a start succeeds.
func New(path string, now func() time.Time) *Board {
	if now == nil {
		now = time.Now
	}
	b := &Board{path: path, now: now}
	if path == "" {
		return b
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return b
	}
	var f file
	if json.Unmarshal(data, &f) != nil {
		return b
	}
	at := now().UnixMilli()
	for _, c := range f.Conditions {
		if c.ResolvedMS == 0 && c.Code != PositionsUnmanaged {
			c.ResolvedMS, c.UpdatedMS = at, at
		}
		b.items = append(b.items, c)
	}
	b.save()
	return b
}

// Set opens the condition or updates the message of the open one.
func (b *Board) Set(code, key, message string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	at := b.now().UnixMilli()
	for i := range b.items {
		c := &b.items[i]
		if c.Code == code && c.Key == key && c.ResolvedMS == 0 {
			if c.Message != message {
				c.Message, c.UpdatedMS = message, at
				b.save()
			}
			return
		}
	}
	b.items = append(b.items, Condition{Code: code, Key: key, Message: message, SinceMS: at, UpdatedMS: at})
	b.save()
}

// Clear resolves the open condition of code and key.
func (b *Board) Clear(code, key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	at := b.now().UnixMilli()
	for i := range b.items {
		c := &b.items[i]
		if c.Code == code && c.Key == key && c.ResolvedMS == 0 {
			c.ResolvedMS, c.UpdatedMS = at, at
			b.save()
			return
		}
	}
}

// Conditions returns the open and the recently resolved conditions.
func (b *Board) Conditions() []Condition {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.items)
}

// save drops old resolved conditions and replaces the file (mu held).
func (b *Board) save() {
	cut := b.now().Add(-resolvedKept).UnixMilli()
	b.items = slices.DeleteFunc(b.items, func(c Condition) bool { return c.ResolvedMS > 0 && c.ResolvedMS < cut })
	slices.SortStableFunc(b.items, func(x, y Condition) int { return cmp.Compare(x.SinceMS, y.SinceMS) })
	if over := len(b.items) - 50; over > 0 {
		b.items = slices.Delete(b.items, 0, over)
	}
	if b.path == "" {
		return
	}
	data, err := json.Marshal(file{Conditions: b.items})
	if err == nil {
		err = replace(b.path, data)
	}
	if err != nil {
		log.Warn("write bot status file fail", zap.Error(err))
	}
}

func replace(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".status-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

var process = sync.OnceValue(func() *Board { return New(os.Getenv(EnvFile), nil) })

// Set opens a condition on the board of this process.
func Set(code, key, message string) { process().Set(code, key, message) }

// Clear resolves a condition on the board of this process.
func Clear(code, key string) { process().Clear(code, key) }

// Conditions lists the board of this process.
func Conditions() []Condition { return process().Conditions() }
