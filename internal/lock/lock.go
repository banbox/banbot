//go:build !deadlock

// Package lock exposes Mutex and RWMutex. By default they are the standard
// library types (zero overhead); building with -tags deadlock swaps them for
// github.com/sasha-s/go-deadlock to detect lock-order inversions and long waits.
package lock

import "sync"

// Mutex is sync.Mutex (go-deadlock's Mutex under the deadlock build tag).
type Mutex = sync.Mutex

// RWMutex is sync.RWMutex (go-deadlock's RWMutex under the deadlock build tag).
type RWMutex = sync.RWMutex

// Enabled reports whether deadlock detection is compiled in.
const Enabled = false
