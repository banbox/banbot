package signal

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/banbox/banbot/internal/publictext"
)

const (
	journalSegmentBytes = 5 << 20
	journalSegments     = 3 // the live file and two older ones
	maxEventPage        = 1000
	defaultEventPage    = 200
)

// FileJournal is the append-only event log of one account in <dir>/events.jsonl. When the file reaches its size
// limit it becomes events.1.jsonl (and so on); the oldest segment is dropped. Sequences survive restarts, and an
// empty journal starts at the current time in ms, so a recreated journal never reuses a sequence.
type FileJournal struct {
	dir     string
	clock   func() int64
	maxSize int64

	mu   sync.Mutex
	last int64
	size int64
}

func segmentName(n int) string {
	if n == 0 {
		return "events.jsonl"
	}
	return fmt.Sprintf("events.%d.jsonl", n)
}

// OpenFileJournal opens or creates the journal of dir.
func OpenFileJournal(dir string, clock func() int64) (*FileJournal, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	j := &FileJournal{dir: dir, clock: clock, maxSize: journalSegmentBytes}
	for n := 0; n < journalSegments && j.last == 0; n++ {
		events, err := readSegment(filepath.Join(dir, segmentName(n)))
		if err != nil {
			return nil, err
		}
		for _, e := range events {
			j.last = max(j.last, e.Seq)
		}
	}
	path := filepath.Join(dir, segmentName(0))
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return j, nil
	}
	if err != nil {
		return nil, err
	}
	// a line torn by a crash must not swallow the next event
	if len(raw) > 0 && raw[len(raw)-1] != '\n' {
		raw = append(raw, '\n')
		if err = os.WriteFile(path, raw, 0o600); err != nil {
			return nil, err
		}
	}
	j.size = int64(len(raw))
	return j, nil
}

func readSegment(path string) ([]Event, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []Event
	scan := bufio.NewScanner(bytes.NewReader(raw))
	scan.Buffer(make([]byte, 0, 64<<10), len(raw)+1)
	for scan.Scan() {
		var e Event
		if json.Unmarshal(scan.Bytes(), &e) == nil && e.Seq > 0 {
			out = append(out, e)
		}
	}
	return out, scan.Err()
}

// Append assigns the next sequence and writes e.
func (j *FileJournal) Append(e Event) (int64, error) {
	e = publicEvent(e)
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.last == 0 {
		e.Seq = max(1, j.clock())
	} else {
		e.Seq = j.last + 1
	}
	line, err := json.Marshal(e)
	if err != nil {
		return 0, err
	}
	line = append(line, '\n')
	if j.size > 0 && j.size+int64(len(line)) > j.maxSize {
		for n := journalSegments - 1; n > 0; n-- {
			err = os.Rename(filepath.Join(j.dir, segmentName(n-1)), filepath.Join(j.dir, segmentName(n)))
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return 0, err
			}
		}
		j.size = 0
	}
	f, err := os.OpenFile(filepath.Join(j.dir, segmentName(0)), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, err
	}
	n, err := f.Write(line)
	j.size += int64(n)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return 0, err
	}
	j.last = e.Seq
	return e.Seq, nil
}

// Latest is the highest sequence stored.
func (j *FileJournal) Latest() int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.last
}

// After returns up to limit events with a sequence above after, oldest first.
func (j *FileJournal) After(after int64, limit int) ([]Event, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if after >= j.last {
		return []Event{}, nil // the usual poll: nothing to read
	}
	var all []Event
	for n := 0; n < journalSegments; n++ {
		events, err := readSegment(filepath.Join(j.dir, segmentName(n)))
		if err != nil {
			return nil, err
		}
		all = append(events, all...)
		if len(events) > 0 && events[0].Seq <= after {
			break
		}
	}
	return pageEvents(all, after, limit), nil
}

func pageEvents(all []Event, after int64, limit int) []Event {
	if limit <= 0 {
		limit = defaultEventPage
	}
	limit = min(limit, maxEventPage)
	out := []Event{}
	for _, e := range all {
		if e.Seq > after && len(out) < limit {
			out = append(out, e)
		}
	}
	return out
}

// MemJournal keeps events in memory (replay, tests).
type MemJournal struct {
	mu     sync.Mutex
	events []Event
}

func (j *MemJournal) Append(e Event) (int64, error) {
	e = publicEvent(e)
	j.mu.Lock()
	defer j.mu.Unlock()
	e.Seq = int64(len(j.events) + 1)
	j.events = append(j.events, e)
	return e.Seq, nil
}

func (j *MemJournal) After(after int64, limit int) ([]Event, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return pageEvents(j.events, after, limit), nil
}

// All returns every event.
func (j *MemJournal) All() []Event {
	j.mu.Lock()
	defer j.mu.Unlock()
	return append([]Event(nil), j.events...)
}

// publicEvent is e as the rule's owner may read it: without stacks and host paths. The script's own notices keep
// their text; only a stack or path in it goes.
func publicEvent(e Event) Event {
	e.Message, e.Detail = publictext.Text(e.Message), publictext.Map(e.Detail)
	return e
}
