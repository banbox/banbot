// Package qdbx holds the QuestDB-specific coordination and recovery tooling of the ORM: cross-process table
// leases, write-then-read visibility waits, and the verified table swap. QuestDB tables are WAL tables, so a
// successful INSERT or CREATE TABLE AS is not yet readable; every dependent read or destructive step goes through
// the types of this package.
package qdbx

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// LockPollInterval is the retry interval of a blocked cross-process lease.
const LockPollInterval = 10 * time.Millisecond

// LockMode is the mode of a cross-process file lease.
type LockMode uint8

const (
	// LockShared lets other holders of the same lease read concurrently.
	LockShared LockMode = iota
	// LockExclusive excludes every other holder.
	LockExclusive
)

// TryLock takes the lease <root>/<name>.lock without blocking. acquired is false when another holder owns it.
// An empty root has no lease and always succeeds.
func TryLock(root, name string, mode LockMode) (release func() error, acquired bool, err error) {
	if root == "" {
		return func() error { return nil }, true, nil
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, false, err
	}
	file, err := os.OpenFile(filepath.Join(root, name+".lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, false, err
	}
	locked, err := tryOSLock(file, mode == LockExclusive)
	if err != nil || !locked {
		closeErr := file.Close()
		return nil, false, errors.Join(err, closeErr)
	}
	release = func() error {
		unlockErr := unlockOSLock(file)
		closeErr := file.Close()
		if unlockErr != nil {
			return errors.Join(unlockErr, closeErr)
		}
		return closeErr
	}
	return release, true, nil
}

// Lock blocks until the lease <root>/<name>.lock is held or ctx ends.
func Lock(ctx context.Context, root, name string, mode LockMode) (func() error, error) {
	for {
		release, acquired, err := TryLock(root, name, mode)
		if err != nil {
			return nil, err
		}
		if acquired {
			return release, nil
		}
		timer := time.NewTimer(LockPollInterval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

// TableLocks guards the logical access of the tables of one storage with a cross-process lease per table and an
// in-process read/write lock per table. The process lease is taken first so the in-process lock is never held
// while waiting for another process. The zero value has no root (no cross-process lease).
type TableLocks struct {
	root string
	mu   sync.Mutex
	rw   map[string]*sync.RWMutex
}

// NewTableLocks creates the locks of the storage whose lease directory is root.
func NewTableLocks(root string) *TableLocks {
	return &TableLocks{root: root}
}

// Root is the lease directory.
func (l *TableLocks) Root() string { return l.root }

func (l *TableLocks) table(name string) *sync.RWMutex {
	l.mu.Lock()
	defer l.mu.Unlock()
	lock := l.rw[name]
	if lock == nil {
		if l.rw == nil {
			l.rw = make(map[string]*sync.RWMutex)
		}
		lock = new(sync.RWMutex)
		l.rw[name] = lock
	}
	return lock
}

// Read makes ordinary reads and writes of the table wait while it is being replaced. The returned guard must be
// held for the full logical operation, not just one SQL statement; release errors are reported to onErr.
func (l *TableLocks) Read(ctx context.Context, name string, onErr func(error)) (func(), error) {
	release, err := Lock(ctx, l.root, name, LockShared)
	if err != nil {
		return nil, err
	}
	lock := l.table(name)
	lock.RLock()
	return func() {
		lock.RUnlock()
		if err := release(); err != nil && onErr != nil {
			onErr(err)
		}
	}, nil
}

// ReadExclusiveProcess serializes a metadata writer with table replacement and other processes. The in-process
// lock stays shared because the writer appends a new WAL version instead of replacing the table.
func (l *TableLocks) ReadExclusiveProcess(ctx context.Context, name string) (func() error, error) {
	return l.readExclusiveAt(ctx, l.root, name)
}

// ReadExclusiveProcessAt is ReadExclusiveProcess with the lease taken in another directory (the SID allocator's
// shared coordination root); the in-process lock is still this storage's.
func (l *TableLocks) ReadExclusiveProcessAt(ctx context.Context, root, name string) (func() error, error) {
	return l.readExclusiveAt(ctx, root, name)
}

func (l *TableLocks) readExclusiveAt(ctx context.Context, root, name string) (func() error, error) {
	release, err := Lock(ctx, root, name, LockExclusive)
	if err != nil {
		return nil, err
	}
	lock := l.table(name)
	lock.RLock()
	return func() error {
		lock.RUnlock()
		return release()
	}, nil
}

// TryWrite takes the exclusive process lease and the exclusive in-process lock of the table without waiting for
// another process. acquired is false when another process holds the lease.
func (l *TableLocks) TryWrite(name string, onErr func(error)) (release func(), acquired bool, err error) {
	releaseProcess, acquired, err := TryLock(l.root, name, LockExclusive)
	if err != nil || !acquired {
		return nil, acquired, err
	}
	lock := l.table(name)
	lock.Lock()
	return func() {
		lock.Unlock()
		if err := releaseProcess(); err != nil && onErr != nil {
			onErr(err)
		}
	}, true, nil
}

// Exclusive blocks until it holds the exclusive process lease and the exclusive in-process lock.
func (l *TableLocks) Exclusive(ctx context.Context, name string) (func() error, error) {
	releaseProcess, err := Lock(ctx, l.root, name, LockExclusive)
	if err != nil {
		return nil, err
	}
	lock := l.table(name)
	lock.Lock()
	return func() error {
		lock.Unlock()
		return releaseProcess()
	}, nil
}

// TryExclusive is Exclusive without waiting for another process.
func (l *TableLocks) TryExclusive(name string) (func() error, bool, error) {
	releaseProcess, acquired, err := TryLock(l.root, name, LockExclusive)
	if err != nil || !acquired {
		return nil, acquired, err
	}
	lock := l.table(name)
	lock.Lock()
	return func() error {
		lock.Unlock()
		return releaseProcess()
	}, true, nil
}
