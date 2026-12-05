// Package lifecycle records process transitions in an optional local journal.
package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"time"
)

const (
	maxEvents      = 64
	startupEvents  = 16
	shutdownEvents = 16
)

type Event struct {
	AtMS   int64  `json:"at_ms"`
	Kind   string `json:"kind"`
	Result string `json:"result"`
}

type Run struct {
	StartedMS int64   `json:"started_ms"`
	StoppedMS int64   `json:"stopped_ms,omitempty"`
	Events    []Event `json:"events"`
}

type Snapshot struct {
	Current  *Run `json:"current"`
	Previous *Run `json:"previous"`
}

type Journal struct {
	mu        sync.Mutex
	path      string
	lock      *os.File
	current   *Run
	previous  *Run
	changes   chan struct{}
	stopStart int // index of stop_requested, or -1 before BeginStop
}

// Open starts a run and carries forward the immediately preceding run. A run
// recovered without StoppedMS remains interrupted. The parent directory must
// already exist. An empty path or unavailable journal disables recording.
func Open(path string) *Journal {
	if path == "" {
		return nil
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return nil
	}
	// Lock a separate file whose inode survives snapshot replacement. Keep the
	// sidecar in place after closing it so all writers lock the same inode.
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil
	}
	if err = lockFile(lock); err != nil {
		lock.Close()
		return nil
	}
	previous, err := loadPrevious(path)
	if err != nil {
		lock.Close()
		return nil
	}
	j := &Journal{
		path: path, lock: lock, previous: previous,
		current: &Run{StartedMS: time.Now().UnixMilli(), Events: make([]Event, 0, maxEvents)},
		changes: make(chan struct{}), stopStart: -1,
	}
	if err := j.persist(); err != nil {
		lock.Close()
		return nil
	}
	return j
}

// Record appends a transition. Kind and result are labels supplied by the caller.
func (j *Journal) Record(kind, result string) {
	if j == nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.lock == nil {
		return
	}
	j.appendEvent(time.Now().UnixMilli(), kind, result)
	j.publish()
}

// BeginStop records the shutdown request and the actions this shutdown does not perform.
func (j *Journal) BeginStop() {
	if j == nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.lock == nil || j.stopStart >= 0 {
		return
	}
	at := time.Now().UnixMilli()
	j.stopStart = len(j.current.Events)
	j.appendEvent(at, "stop_requested", "started")
	j.appendEvent(at, "cancel_orders", "not_performed")
	j.appendEvent(at, "order_finality", "not_performed")
	j.appendEvent(at, "positions", "not_performed")
	j.publish()
}

// Finish records a process return after cleanup and releases journal ownership.
func (j *Journal) Finish(err error) {
	if j == nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.lock == nil {
		return
	}
	at := time.Now().UnixMilli()
	result := "ok"
	if abnormal(err) {
		result = "failed"
		j.appendEvent(at, "error", result)
	}
	j.current.StoppedMS = at
	j.appendEvent(at, "stopped", result)
	j.publish()
	j.lock.Close()
	j.lock = nil
}

// Snapshot returns a copy that callers may modify independently.
func (j *Journal) Snapshot() Snapshot {
	if j == nil {
		return Snapshot{}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return Snapshot{Current: cloneRun(j.current), Previous: cloneRun(j.previous)}
}

// Changes returns the current generation. Obtain it before reading Snapshot
// so a concurrent update cannot be missed, then obtain a new generation after it closes.
func (j *Journal) Changes() <-chan struct{} {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.changes
}

func cloneRun(run *Run) *Run {
	if run == nil {
		return nil
	}
	copy := *run
	copy.Events = slices.Clone(run.Events)
	return &copy
}

func abnormal(err error) bool {
	if err == nil {
		return false
	}
	// A named return may be a nil concrete error pointer converted to error.
	value := reflect.ValueOf(err)
	if value.Kind() == reflect.Pointer && value.IsNil() {
		return false
	}
	switch wrapped := err.(type) {
	case interface{ Unwrap() []error }:
		for _, child := range wrapped.Unwrap() {
			if abnormal(child) {
				return true
			}
		}
		return false
	case interface{ Unwrap() error }:
		if child := wrapped.Unwrap(); child != nil {
			return abnormal(child)
		}
	}
	return !errors.Is(err, context.Canceled)
}

func (j *Journal) appendEvent(at int64, kind, result string) {
	events := j.current.Events
	if len(events) == maxEvents {
		// Keep the startup and early shutdown transitions plus the newest tail.
		drop := startupEvents
		if j.stopStart >= 0 && j.stopStart <= drop {
			drop = j.stopStart + shutdownEvents
		} else if j.stopStart > drop {
			j.stopStart--
		}
		copy(events[drop:], events[drop+1:])
		events = events[:len(events)-1]
	}
	j.current.Events = append(events, Event{AtMS: at, Kind: kind, Result: result})
}

func (j *Journal) publish() {
	_ = j.persist()
	close(j.changes)
	j.changes = make(chan struct{})
}

func loadPrevious(path string) (*Run, error) {
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("lifecycle: journal path must be a regular file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var saved Snapshot
	if json.Unmarshal(data, &saved) != nil {
		return nil, nil
	}
	for _, run := range []*Run{saved.Current, saved.Previous} {
		if run != nil && run.StartedMS > 0 && run.StoppedMS >= 0 && run.Events != nil && len(run.Events) <= maxEvents {
			return run, nil
		}
	}
	return nil, nil
}

func (j *Journal) persist() error {
	data, err := json.Marshal(Snapshot{Current: j.current, Previous: j.previous})
	if err != nil {
		return err
	}
	dir := filepath.Dir(j.path)
	file, err := os.CreateTemp(dir, ".lifecycle-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err = errors.Join(err, closeErr); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), j.path); err != nil {
		return err
	}
	// Sync the rename where supported. The replacement is already visible.
	if parent, err := os.Open(dir); err == nil {
		_ = parent.Sync()
		_ = parent.Close()
	}
	return nil
}
