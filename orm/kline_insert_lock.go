package orm

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/qdbx"
)

const (
	klineInsertWaitTimeout = 5 * time.Minute
	klineInsertWaitPoll    = 100 * time.Millisecond
	klineInsertMaxRetry    = 10
)

type klineInsertLockOwner struct {
	PID   int    `json:"pid"`
	Token string `json:"token"`
}

type heldKlineInsertLock struct {
	file  *os.File
	token string
}

// heldInsertLocks are the file locks one Storage holds, by lock file path.
type heldInsertLocks struct {
	mu sync.Mutex
	m  map[string]heldKlineInsertLock
}

func (h *heldInsertLocks) put(path string, l heldKlineInsertLock) {
	h.mu.Lock()
	if h.m == nil {
		h.m = make(map[string]heldKlineInsertLock)
	}
	h.m[path] = l
	h.mu.Unlock()
}

// take removes and returns the lock of path when its token matches.
func (h *heldInsertLocks) take(path, token string) (heldKlineInsertLock, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	held, ok := h.m[path]
	if !ok || held.token != token {
		return heldKlineInsertLock{}, false
	}
	delete(h.m, path)
	return held, true
}

// heldInserts is the held-lock table of the storage; a Queries without a Storage has a private one.
func (q *Queries) heldInserts() *heldInsertLocks {
	if q.storage == nil {
		return &heldInsertLocks{}
	}
	return Attached[heldInsertLocks](q.storage)
}

func klineInsertLockRoot() string {
	dataDir := config.GetDataDirSafe()
	if dataDir == "" {
		return ""
	}
	return filepath.Join(dataDir, "locks", "kline_insert")
}

func (q *Queries) insertLockRoot() string {
	if q.storage != nil {
		return filepath.Join(q.storage.ProcessLockRoot(), "kline_insert")
	}
	return klineInsertLockRoot()
}

func klineInsertLockPath(root string, sid int32, timeframe string) string {
	tfKey := base64.RawURLEncoding.EncodeToString([]byte(timeframe))
	return filepath.Join(root, strconv.FormatInt(int64(sid), 10)+"_"+tfKey+".lock")
}

func (q *Queries) acquireInsertFileLock(root string, sid int32, timeframe string, ts time.Time) (bool, error) {
	if root == "" {
		return true, nil
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return false, err
	}
	path := klineInsertLockPath(root, sid, timeframe)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return false, err
	}
	locked, err := tryKlineInsertOSLock(f)
	if err != nil || !locked {
		_ = f.Close()
		return false, err
	}
	token := qdbx.NormalizeTimestamp(ts).Format(time.RFC3339Nano)
	owner := klineInsertLockOwner{PID: os.Getpid(), Token: token}
	data, err := json.Marshal(owner)
	if err == nil {
		err = f.Truncate(0)
	}
	if err == nil {
		_, err = f.Seek(0, 0)
	}
	if err == nil {
		_, err = f.Write(data)
	}
	if err != nil {
		_ = unlockKlineInsertOSLock(f)
		_ = f.Close()
		return false, err
	}
	q.heldInserts().put(path, heldKlineInsertLock{file: f, token: token})
	return true, nil
}

func (q *Queries) releaseInsertFileLock(root string, sid int32, timeframe string, ts time.Time) error {
	if root == "" {
		return nil
	}
	path := klineInsertLockPath(root, sid, timeframe)
	token := qdbx.NormalizeTimestamp(ts).Format(time.RFC3339Nano)
	held, ok := q.heldInserts().take(path, token)
	if !ok {
		return nil
	}
	unlockErr := unlockKlineInsertOSLock(held.file)
	closeErr := held.file.Close()
	if unlockErr != nil {
		return unlockErr
	}
	return closeErr
}

func klineInsertFileLockActive(root string, sid int32, timeframe string) (bool, error) {
	if root == "" {
		return false, nil
	}
	path := klineInsertLockPath(root, sid, timeframe)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return false, err
	}
	locked, err := tryKlineInsertOSLock(f)
	if err != nil {
		_ = f.Close()
		return false, err
	}
	if !locked {
		_ = f.Close()
		return true, nil
	}
	unlockErr := unlockKlineInsertOSLock(f)
	closeErr := f.Close()
	if unlockErr != nil {
		return false, unlockErr
	}
	return false, closeErr
}

func waitForKlineInsertCompletion(ctx context.Context, poll, inactiveGrace time.Duration,
	covered func() (bool, error), active func() (bool, error)) (bool, error) {
	var inactiveAt time.Time
	for {
		complete, err := covered()
		if err != nil || complete {
			return complete, err
		}
		isActive, err := active()
		if err != nil {
			return false, err
		}
		if isActive {
			inactiveAt = time.Time{}
		} else if inactiveGrace <= 0 {
			return false, nil
		} else if inactiveAt.IsZero() {
			inactiveAt = time.Now()
		} else if time.Since(inactiveAt) >= inactiveGrace {
			return false, nil
		}

		timer := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return false, ctx.Err()
		case <-timer.C:
		}
	}
}
