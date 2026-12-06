package scriptsignal

import "sync"

// throttle limits notifications per key (script + symbol). The first message
// of a window passes; later ones inside the window are counted and reported as
// Suppressed on the next delivered message.
type throttle struct {
	mu       sync.Mutex
	interval int64 // ms
	items    map[string]*throttleItem
}

type throttleItem struct {
	lastMS     int64
	suppressed int
}

func newThrottle(intervalMS int64) *throttle {
	return &throttle{interval: intervalMS, items: make(map[string]*throttleItem)}
}

// allow reports whether a message for key may be delivered at nowMS and, when
// it can, how many earlier messages were suppressed.
func (t *throttle) allow(key string, nowMS int64) (bool, int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	it := t.items[key]
	if it == nil {
		t.items[key] = &throttleItem{lastMS: nowMS}
		return true, 0
	}
	if t.interval > 0 && nowMS-it.lastMS < t.interval {
		it.suppressed++
		return false, 0
	}
	n := it.suppressed
	it.suppressed, it.lastMS = 0, nowMS
	return true, n
}

// forget drops every key of a removed script so the map does not grow.
func (t *throttle) forget(prefix string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for k := range t.items {
		if len(k) > len(prefix) && k[:len(prefix)] == prefix {
			delete(t.items, k)
		}
	}
}
