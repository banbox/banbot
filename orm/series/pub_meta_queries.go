package series

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
)

// insKlineLocks is the in-process lock map of one Storage for active kline insert jobs.
// Key format: "<sid>/<timeframe>"  Value: ts assigned during AddInsKline.
// This avoids false "locked" detection caused by QuestDB WAL async commit lag:
// DelInsKline writes is_deleted=true to QuestDB but the WAL row may not be
// visible to LATEST BY queries immediately, making a subsequent GetInsKline
// see the old lock row and incorrectly block the next insert.
type insKlineLocks struct {
	mu sync.Mutex
	m  map[string]time.Time
}

// claim registers key unless it is held; seed supplies the timestamp of the claim while the lock is held, so
// two claimants never both reserve a version.
func (l *insKlineLocks) claim(key string, seed func() (time.Time, error)) (time.Time, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, locked := l.m[key]; locked {
		return time.Time{}, false, nil
	}
	ts, err := seed()
	if err != nil {
		return time.Time{}, false, err
	}
	if l.m == nil {
		l.m = make(map[string]time.Time)
	}
	l.m[key] = ts
	return ts, true, nil
}

func (l *insKlineLocks) release(key string) {
	l.mu.Lock()
	delete(l.m, key)
	l.mu.Unlock()
}

func (l *insKlineLocks) get(key string) (time.Time, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ts, ok := l.m[key]
	return ts, ok
}

// insLocks is the insert-lock map of the storage; a Queries without a Storage has a private one.
func (q Store) insLocks() *insKlineLocks {
	if q.Store == nil {
		return &insKlineLocks{}
	}
	return storage.Attached[insKlineLocks](q.Store)
}

func insKlineLockKey(sid int32, timeframe string) string {
	return fmt.Sprintf("%d/%s", sid, timeframe)
}

func (q Store) insertLockKey(sid int32, timeframe string) string {
	key := insKlineLockKey(sid, timeframe)
	if q.Store != nil {
		key = q.Store.Identity() + "\x00" + key
	}
	return key
}

func (q Store) ReleaseInsertOwnership(sid int32, timeframe string, ts time.Time) error {
	err := q.ReleaseInsertFileLock(q.InsertLockRoot(), sid, timeframe, ts)
	q.insLocks().release(q.insertLockKey(sid, timeframe))
	return err
}

type AddInsKlineParams struct {
	Sid       int32  `json:"sid"`
	Timeframe string `json:"timeframe"`
	StartMs   int64  `json:"start_ms"`
	StopMs    int64  `json:"stop_ms"`
}

func (q Store) GetInsKline(ctx context.Context, sid int32, timeframe string) (*orm.InsKline, error) {
	return q.SeriesBackend().GetInsKline(ctx, q.Queries, sid, timeframe)
}

func (q Store) getInsKlineQuest(ctx context.Context, sid int32, timeframe string) (*orm.InsKline, error) {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "ins_kline_q")
	if lockErr != nil {
		return nil, lockErr
	}
	defer unlock()
	load := func() (*orm.InsKline, error) {
		row := q.DB.QueryRow(ctx, `SELECT sid, timeframe, ts, start_ms, stop_ms
FROM (SELECT * FROM ins_kline_q
  LATEST BY sid, timeframe WHERE sid = $1 AND timeframe = $2)
WHERE sid = $1 AND timeframe = $2 AND coalesce(is_deleted, false) = false`, sid, timeframe)
		var i orm.InsKline
		if err := row.Scan(&i.Sid, &i.Timeframe, &i.Ts, &i.StartMs, &i.StopMs); err != nil {
			if storage.IsNotFound(err) {
				return nil, nil
			}
			return nil, err
		}
		return &i, nil
	}
	item, err := load()
	if err != nil {
		repaired, repairErr := q.SeriesBackend().RepairMissingPartition(ctx, q.Queries, err, "GetInsKline")
		if repairErr != nil {
			return nil, repairErr
		}
		if repaired {
			return load()
		}
	}
	return item, err
}

func (q Store) GetAllInsKlines(ctx context.Context) ([]*orm.InsKline, error) {
	return q.SeriesBackend().GetAllInsKlines(ctx, q.Queries)
}

func (q Store) getAllInsKlinesQuest(ctx context.Context) ([]*orm.InsKline, error) {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "ins_kline_q")
	if lockErr != nil {
		return nil, lockErr
	}
	defer unlock()
	load := func() ([]*orm.InsKline, error) {
		rows, err := q.DB.Query(ctx, `SELECT sid, timeframe, ts, start_ms, stop_ms
FROM (SELECT * FROM ins_kline_q
  LATEST BY sid, timeframe)
WHERE coalesce(is_deleted, false) = false`)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []*orm.InsKline
		for rows.Next() {
			var i orm.InsKline
			if err := rows.Scan(&i.Sid, &i.Timeframe, &i.Ts, &i.StartMs, &i.StopMs); err != nil {
				return nil, err
			}
			out = append(out, &i)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return out, nil
	}
	items, err := load()
	if err != nil {
		repaired, repairErr := q.SeriesBackend().RepairMissingPartition(ctx, q.Queries, err, "GetAllInsKlines")
		if repairErr != nil {
			return nil, repairErr
		}
		if repaired {
			return load()
		}
	}
	return items, err
}

func (q Store) DelInsKline(ctx context.Context, sid int32, timeframe string, ts time.Time) error {
	return q.SeriesBackend().DelInsKline(ctx, q.Queries, sid, timeframe, ts)
}

func (q Store) delInsKlinePgOwned(ctx context.Context, sid int32, timeframe string, ts time.Time) error {
	err := q.delInsKlinePg(ctx, sid, timeframe)
	releaseErr := q.ReleaseInsertOwnership(sid, timeframe, ts)
	if err != nil {
		return err
	}
	return releaseErr
}

func (q Store) delInsKlineQuest(ctx context.Context, sid int32, timeframe string, ts time.Time) error {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "ins_kline_q")
	if lockErr != nil {
		return lockErr
	}
	defer unlock()
	deleteTS, versionErr := q.ReserveMetadataVersions(ctx, "ins_kline_q", 1, ts)
	if versionErr != nil {
		return versionErr
	}
	write := func() error {
		_, err := q.DB.Exec(ctx, `INSERT INTO ins_kline_q (sid, timeframe, ts, start_ms, stop_ms, is_deleted)
	VALUES ($1, $2, $3, 0, 0, true)`, sid, timeframe, deleteTS)
		return err
	}
	err := write()
	if err != nil {
		repaired, repairErr := q.SeriesBackend().RepairMissingPartition(ctx, q.Queries, err, "DelInsKline")
		if repairErr != nil {
			return repairErr
		}
		if repaired {
			err = write()
		}
	}
	// Keep the table access guard through ownership release so a compact cannot
	// replace the lease table in the middle of this logical operation.
	releaseErr := q.ReleaseInsertOwnership(sid, timeframe, ts)
	if err != nil {
		return err
	}
	q.MarkTableForCompact("ins_kline_q", 1)
	return releaseErr
}

func (q Store) AddInsKline(ctx context.Context, arg AddInsKlineParams) (time.Time, error) {
	key := q.insertLockKey(arg.Sid, arg.Timeframe)
	ts, held, err := q.insLocks().claim(key, func() (time.Time, error) {
		return q.SeriesBackend().InsKlineVersion(ctx, q.Queries)
	})
	if err != nil || !held {
		return time.Time{}, err
	}
	claimed, err := q.AcquireInsertFileLock(q.InsertLockRoot(), arg.Sid, arg.Timeframe, ts)
	if err != nil || !claimed {
		q.insLocks().release(key)
		return time.Time{}, err
	}
	return q.SeriesBackend().AddInsKline(ctx, q.Queries, arg, ts)
}

// addInsKlinePg records the pending insert of arg on TimescaleDB, where the row is the lease: a taken row
// releases the file lock again.
func (q Store) addInsKlinePg(ctx context.Context, arg AddInsKlineParams, ts time.Time) (time.Time, error) {
	claimed, err := q.tryAddInsKlinePg(ctx, arg)
	if err != nil || !claimed {
		_ = q.ReleaseInsertOwnership(arg.Sid, arg.Timeframe, ts)
		return time.Time{}, err
	}
	return ts, nil
}

// addInsKlineQuest appends the pending insert of arg as a new version of ins_kline_q.
func (q Store) addInsKlineQuest(ctx context.Context, arg AddInsKlineParams, ts time.Time) (time.Time, error) {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "ins_kline_q")
	if lockErr != nil {
		return time.Time{}, lockErr
	}
	defer unlock()

	write := func() error {
		_, err := q.DB.Exec(ctx, `INSERT INTO ins_kline_q (sid, timeframe, ts, start_ms, stop_ms, is_deleted)
VALUES ($1, $2, $3, $4, $5, false)`, arg.Sid, arg.Timeframe, ts, arg.StartMs, arg.StopMs)
		return err
	}
	err := write()
	if err != nil {
		repaired, repairErr := q.SeriesBackend().RepairMissingPartition(ctx, q.Queries, err, "AddInsKline")
		if repairErr != nil {
			err = repairErr
		} else if repaired {
			err = write()
		}
	}
	if err != nil {
		_ = q.ReleaseInsertOwnership(arg.Sid, arg.Timeframe, ts)
		return time.Time{}, err
	}
	return ts, nil
}
