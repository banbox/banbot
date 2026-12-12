package lock

import "sync"

// KeyedMutex serializes work per comparable key (usually a small struct). The zero value is ready to use. Mutexes
// are created on first use and kept for the life of the owner: the key spaces it guards (tables, groups,
// instruments of one storage) are small and bounded.
type KeyedMutex[K comparable] struct {
	m sync.Map // K -> *sync.Mutex
}

// Lock blocks until the mutex of key is held and returns the function that releases it.
func (k *KeyedMutex[K]) Lock(key K) (unlock func()) {
	mu, ok := k.m.Load(key)
	if !ok {
		mu, _ = k.m.LoadOrStore(key, new(sync.Mutex))
	}
	m := mu.(*sync.Mutex)
	m.Lock()
	return m.Unlock
}

// TryLock is Lock without blocking; ok is false when the key is held.
func (k *KeyedMutex[K]) TryLock(key K) (unlock func(), ok bool) {
	mu, loaded := k.m.Load(key)
	if !loaded {
		mu, _ = k.m.LoadOrStore(key, new(sync.Mutex))
	}
	m := mu.(*sync.Mutex)
	if !m.TryLock() {
		return nil, false
	}
	return m.Unlock, true
}

// LastSeen remembers the millisecond timestamp of the last attempt per key, so periodic syncs can skip keys they
// ran recently. The zero value is ready to use.
type LastSeen[K comparable] struct {
	m sync.Map // K -> int64
}

// Last returns the recorded timestamp of key.
func (s *LastSeen[K]) Last(key K) (int64, bool) {
	v, ok := s.m.Load(key)
	if !ok {
		return 0, false
	}
	return v.(int64), true
}

// Mark records nowMS as the last attempt of key.
func (s *LastSeen[K]) Mark(key K, nowMS int64) { s.m.Store(key, nowMS) }

// Forget drops the record of key, so the next attempt runs immediately.
func (s *LastSeen[K]) Forget(key K) { s.m.Delete(key) }
