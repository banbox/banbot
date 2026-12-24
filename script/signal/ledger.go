package signal

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// The ledger is what limits and de-duplication remember across calls and restarts.

// LedgerStore persists one JSON document per id.
type LedgerStore interface {
	Load(id string, v any) error // a missing document leaves v unchanged
	Save(id string, v any) error
}

const (
	accountLedgerID = "account.limits" // rule names cannot contain a dot
	guardLedgerID   = "account.guards"

	defaultEntriesPerDay = 20
	defaultNotionalFac   = 5
	exitRetryMS          = 60_000
	doneRetentionMS      = 7 * 86400_000
	maxDoneKeys          = 2000
)

type ruleLedger struct {
	Mode  string           `json:"mode"` // hash and dry_run: a change forgets what was done
	Once  bool             `json:"once,omitempty"`
	Last  map[string]int64 `json:"last,omitempty"`  // symbol -> last firing
	Fires []int64          `json:"fires,omitempty"` // firings inside the max_fires window
	Done  map[string]int64 `json:"done,omitempty"`  // de-duplication key -> time
	// Stops is the last stop reported per order, so that a trailing stop is not logged every tick.
	Stops map[string]float64 `json:"stops,omitempty"`
	// Opened are the order ids of submitted entries, so that a later rejection is recorded.
	Opened map[string]int64 `json:"opened,omitempty"`
}

type accountLedger struct {
	Day      int64   `json:"day"`
	Entries  int     `json:"entries"`
	Notional float64 `json:"notional"`
}

// init applies mode (hash|dry_run). A change re-arms the rule; a new version of a rule that stays in the same
// dry_run keeps the entries of the current bar done, so publishing never repeats one.
func (l *ruleLedger) init(mode string) {
	if l.Mode != mode {
		_, was, _ := strings.Cut(l.Mode, "|")
		if _, is, _ := strings.Cut(mode, "|"); was == is {
			maps.DeleteFunc(l.Done, func(k string, _ int64) bool { return !strings.HasPrefix(k, "enter|") })
		} else {
			l.Done = nil
		}
		l.Mode, l.Once, l.Stops = mode, false, nil
	}
	if l.Last == nil {
		l.Last = map[string]int64{}
	}
	if l.Done == nil {
		l.Done = map[string]int64{}
	}
	if l.Stops == nil {
		l.Stops = map[string]float64{}
	}
}

// held reports why a notice or an entry of symbol may not fire now; "" when it may.
func (l *ruleLedger) held(lim Limits, symbol string, now int64) refusal {
	if lim.Once && l.Once {
		return deny("once", "once: the rule has already fired")
	}
	if lim.CooldownSec > 0 {
		if last, ok := l.Last[symbol]; ok && now-last < lim.CooldownSec*1000 {
			return overLimit("cooldown", "cooldown of "+strconv.FormatInt(lim.CooldownSec, 10)+"s", "cooldown_sec", lim.CooldownSec, (now-last)/1000)
		}
	}
	if lim.MaxFires > 0 {
		l.trim(lim, now)
		if len(l.Fires) >= lim.MaxFires {
			return overLimit("max_fires", "max_fires "+strconv.Itoa(lim.MaxFires)+" reached", "max_fires", lim.MaxFires, len(l.Fires))
		}
	}
	return refusal{}
}

func (l *ruleLedger) trim(lim Limits, now int64) {
	if lim.FireWindowSec > 0 {
		l.Fires = slices.DeleteFunc(l.Fires, func(ts int64) bool { return now-ts >= lim.FireWindowSec*1000 })
	}
}

func (l *ruleLedger) fired(lim Limits, symbol string, now int64) {
	l.Once = true
	l.Last[symbol] = now
	if lim.MaxFires > 0 {
		l.Fires = append(l.Fires, now)
		l.trim(lim, now)
	}
}

// opened remembers the order of a submitted entry for a week.
func (l *ruleLedger) opened(id, now int64) {
	if l.Opened == nil {
		l.Opened = map[string]int64{}
	}
	for k, at := range l.Opened {
		if now-at > doneRetentionMS {
			delete(l.Opened, k)
		}
	}
	l.Opened[orderKey(id)] = now
}

// ledgerSnapshot is what an entry that was not placed gives back.
type ledgerSnapshot struct {
	once  bool
	last  map[string]int64
	fires []int64
	done  map[string]int64
}

func (l *ruleLedger) snapshot() ledgerSnapshot {
	return ledgerSnapshot{l.Once, maps.Clone(l.Last), slices.Clone(l.Fires), maps.Clone(l.Done)}
}

func (l *ruleLedger) restore(s ledgerSnapshot) {
	l.Once, l.Last, l.Fires, l.Done = s.once, s.last, s.fires, s.done
}

// done reports whether key was recorded less than ttl ms ago (ttl 0: ever).
func (l *ruleLedger) done(key string, now, ttl int64) bool {
	at, ok := l.Done[key]
	return ok && (ttl <= 0 || now-at < ttl)
}

func (l *ruleLedger) mark(key string, now int64) {
	l.Done[key] = now
	if len(l.Done) > maxDoneKeys {
		for k, at := range l.Done {
			if now-at > doneRetentionMS || len(l.Done) > maxDoneKeys {
				delete(l.Done, k)
			}
		}
	}
}

// reserve counts one entry of cost against the account's day.
func (a *accountLedger) reserve(lim AccountLimits, maxCost, cost float64, now int64) refusal {
	if day := now / 86400_000; day != a.Day {
		*a = accountLedger{Day: day}
	}
	maxEntries := lim.MaxEntriesPerDay
	if maxEntries <= 0 {
		maxEntries = defaultEntriesPerDay
	}
	maxNotional := lim.MaxDailyNotional
	if maxNotional <= 0 {
		maxNotional = defaultNotionalFac * maxCost
	}
	if a.Entries >= maxEntries {
		return overLimit("account_entries_per_day", "account limit of "+strconv.Itoa(maxEntries)+" rule entries per day reached", "max_entries_per_day", maxEntries, a.Entries)
	}
	if a.Notional+cost > maxNotional+1e-9 {
		return overLimit("account_daily_notional", "account daily notional limit "+strconv.FormatFloat(maxNotional, 'f', -1, 64)+" reached", "max_daily_notional", maxNotional, a.Notional+cost)
	}
	a.Entries++
	a.Notional += cost
	return refusal{}
}

func (a *accountLedger) release(cost float64) {
	a.Entries = max(0, a.Entries-1)
	a.Notional = max(0, a.Notional-cost)
}

// FileLedger keeps the documents in <dir>/<id>.json.
type FileLedger struct {
	dir string
	mu  sync.Mutex
}

func NewFileLedger(dir string) *FileLedger { return &FileLedger{dir: dir} }

func (s *FileLedger) path(id string) string {
	return filepath.Join(s.dir, unsafeID.ReplaceAllString(id, "_")+".json")
}

func (s *FileLedger) Load(id string, v any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := os.ReadFile(s.path(id))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, v)
}

func (s *FileLedger) Save(id string, v any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return writeFileAtomic(s.path(id), raw)
}

func writeFileAtomic(path string, raw []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// MemLedger keeps the documents in memory.
type MemLedger struct {
	mu sync.Mutex
	m  map[string][]byte
}

func (s *MemLedger) Load(id string, v any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if raw, ok := s.m[id]; ok {
		return json.Unmarshal(raw, v)
	}
	return nil
}

func (s *MemLedger) Save(id string, v any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if s.m == nil {
		s.m = map[string][]byte{}
	}
	s.m[id] = raw
	return nil
}
