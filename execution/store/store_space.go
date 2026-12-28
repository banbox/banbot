package store

import (
	"context"
	"database/sql"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/internal/sqlreclaim"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// Space reclaim of the account database (the policy is internal/sqlreclaim): pages freed by a prune go back to
// the file system, and the -wal file shrinks with them, without an offline VACUUM.
//
//   - at open, while this process owns the file and nothing is in flight, a file of an older build is converted to
//     incremental auto-vacuum (one VACUUM, bounded by size and free disk, atomic) and the freelist is drained;
//   - after PruneSupersededPlans the freed pages are drained the same way;
//   - a maintenance goroutine checks the freelist every sqlreclaim.Every and gives back at most sqlreclaim.SlicesPerRun
//     slices of sqlreclaim.SliceBytes per run, each slice a short write transaction on its own checkout of the single
//     write connection, so a persist-before-send write waits for at most one slice. A file with nothing to give
//     back is only read.
//
// A refusal (disk nearly full, a writer holding the file, a file too large to convert) is logged and skipped; it
// never fails the store or the trading that uses it.
type spaceMaintenance struct {
	opts   sqlreclaim.Options
	cancel context.CancelFunc
	done   chan struct{}
	pruned chan struct{}
}

// prunePeriodically applies the plan retention while the store runs: a robot that stays up for months never passes
// through the open-time prune.
func (s *Store) prunePeriodically(ctx context.Context) {
	timer := time.NewTimer(time.Minute) // soon after the open, which only prunes for a few seconds
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if n, err := s.PruneSupersededPlans(ctx, PlanHistoryKeep()); err != nil && ctx.Err() == nil {
			log.Warn("execution: pruning superseded plans failed", zap.Error(err))
		} else if n > 0 {
			log.Info("execution: pruned superseded plans", zap.Int("plans", n))
		}
		timer.Reset(sqlreclaim.Every)
	}
}

func (s *Store) startSpace(path string) {
	s.space.opts = sqlreclaim.Options{Path: path, Name: "execution store"}
	ctx, cancel := context.WithCancel(context.Background()) // lifetime root of the maintenance, cancelled by Close
	sqlreclaim.Prepare(ctx, s.Db, s.space.opts)
	s.space.cancel, s.space.done = cancel, make(chan struct{})
	goroutine.Go(ctx, "execution.store.reclaim", func() {
		defer close(s.space.done)
		sqlreclaim.Maintain(ctx, func() *sql.DB { return s.Db }, s.space.opts)
	})
	s.space.pruned = make(chan struct{})
	goroutine.Go(ctx, "execution.store.prune", func() {
		defer close(s.space.pruned)
		s.prunePeriodically(ctx)
	})
}

func (s *Store) stopSpace() {
	if s.space.cancel != nil {
		s.space.cancel()
		<-s.space.done
		<-s.space.pruned
	}
}

// ReclaimSpace gives back the freelist pages of the account database in bounded slices (a no-op for a memory
// store). The result says what was done or why it was skipped.
func (s *Store) ReclaimSpace(ctx context.Context) sqlreclaim.Result {
	if s.Db == nil {
		return sqlreclaim.Result{}
	}
	return sqlreclaim.Run(ctx, s.Db, s.space.opts)
}

// drainSpace is ReclaimSpace for the moment right after a bulk prune at open: it keeps going up to
// sqlreclaim.OpenSlices.
func (s *Store) drainSpace(ctx context.Context) {
	if s.Db != nil {
		sqlreclaim.Drain(ctx, s.Db, s.space.opts)
	}
}
