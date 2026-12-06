package script

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"
)

// maxAutoRollbackEvents bounds the persisted event list of one script.
const maxAutoRollbackEvents = 50

// AutoRollbackEvent records one automatic rollback by the health guard.
// To==0 means no healthy version existed and the script was disabled.
type AutoRollbackEvent struct {
	AtMS int64  `json:"atMS"`
	From int    `json:"from"`
	To   int    `json:"to"`
	Name string `json:"name,omitempty"`
}

// EventStore is optionally implemented by a Store that persists auto-rollback
// events (the file store does, in <name>/events.json).
type EventStore interface {
	// AppendAutoRollback appends an event (oldest dropped past 50).
	AppendAutoRollback(name string, ev AutoRollbackEvent) error
	// AutoRollbacks returns the events of a script, oldest first.
	AutoRollbacks(name string) ([]AutoRollbackEvent, error)
}

func (s *fileStore) eventsPath(name string) string {
	return filepath.Join(s.path(name), "events.json")
}

func (s *fileStore) readEvents(name string) ([]AutoRollbackEvent, error) {
	b, err := os.ReadFile(s.eventsPath(name))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var evs []AutoRollbackEvent
	if err := json.Unmarshal(b, &evs); err != nil {
		return nil, nil // a corrupt event log must not affect scripts; start over
	}
	return evs, nil
}

func (s *fileStore) AppendAutoRollback(name string, ev AutoRollbackEvent) error {
	if err := checkName(name); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.load(name); err != nil {
		return err
	}
	evs, _ := s.readEvents(name)
	evs = append(evs, ev)
	if len(evs) > maxAutoRollbackEvents {
		evs = append([]AutoRollbackEvent(nil), evs[len(evs)-maxAutoRollbackEvents:]...)
	}
	b, err := json.Marshal(evs)
	if err != nil {
		return err
	}
	return writeAtomic(s.eventsPath(name), b)
}

func (s *fileStore) AutoRollbacks(name string) ([]AutoRollbackEvent, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readEvents(name)
}

// RecordAutoRollbacks returns a RegistryOptions.OnAutoRollback callback that
// persists events into store when it implements EventStore (else a no-op),
// then calls next if non-nil.
func RecordAutoRollbacks(store Store, next func(name string, from, to int)) func(name string, from, to int) {
	return func(name string, from, to int) {
		if es, ok := store.(EventStore); ok {
			_ = es.AppendAutoRollback(name, AutoRollbackEvent{AtMS: time.Now().UnixMilli(), From: from, To: to})
		}
		if next != nil {
			next(name, from, to)
		}
	}
}
