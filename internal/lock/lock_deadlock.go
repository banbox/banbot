//go:build deadlock

package lock

import deadlock "github.com/sasha-s/go-deadlock"

// Mutex is go-deadlock's Mutex under the deadlock build tag.
type Mutex = deadlock.Mutex

// RWMutex is go-deadlock's RWMutex under the deadlock build tag.
type RWMutex = deadlock.RWMutex

// Enabled reports whether deadlock detection is compiled in.
const Enabled = true
