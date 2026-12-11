package calendar

import (
	"slices"
	"sync"
	"sync/atomic"
)

// Registry maps calendar ids to calendars for one runtime. Get is lock-free; Set and Delete copy the map.
// FullDay is always present under FullDayID and cannot be replaced or removed.
type Registry struct {
	mu sync.Mutex
	m  atomic.Pointer[map[string]*Calendar]
}

// NewRegistry returns a registry that holds only FullDay.
func NewRegistry() *Registry {
	r := &Registry{}
	m := map[string]*Calendar{FullDayID: FullDay}
	r.m.Store(&m)
	return r
}

// Get returns the calendar registered under id.
func (r *Registry) Get(id string) (*Calendar, bool) {
	c, ok := (*r.m.Load())[id]
	return c, ok
}

// Set registers cal under id, replacing an earlier calendar. It reports false, and does nothing, when cal is
// nil or id is FullDayID.
func (r *Registry) Set(id string, cal *Calendar) bool {
	if cal == nil || id == FullDayID {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	old := *r.m.Load()
	m := make(map[string]*Calendar, len(old)+1)
	for k, v := range old {
		m[k] = v
	}
	m[id] = cal
	r.m.Store(&m)
	return true
}

// Delete removes the calendar registered under id.
func (r *Registry) Delete(id string) {
	if id == FullDayID {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	old := *r.m.Load()
	if _, ok := old[id]; !ok {
		return
	}
	m := make(map[string]*Calendar, len(old))
	for k, v := range old {
		if k != id {
			m[k] = v
		}
	}
	r.m.Store(&m)
}

// IDs returns the registered ids in ascending order.
func (r *Registry) IDs() []string {
	m := *r.m.Load()
	ids := make([]string, 0, len(m))
	for k := range m {
		ids = append(ids, k)
	}
	slices.Sort(ids)
	return ids
}
