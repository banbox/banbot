// Package sqlreclaim is the one space policy of the SQLite files banbot owns (the execution account store, the
// order and task databases of orm/sqlitex): a file that was pruned gives its pages back to the file system, and
// its -wal file shrinks too, without an offline VACUUM and without ever failing trading.
//
// The mechanism is SQLite's incremental auto-vacuum. A file in that mode keeps its freed pages on a freelist;
// PRAGMA incremental_vacuum(N) hands at most N of them back, so the work is cut into slices of SliceBytes, each a
// short write transaction on its own connection checkout, which a persist-before-send write waits for at most
// once. Files created by this build are born in that mode (OpenPragmas). A file of an older build is converted
// once, at open, by a full VACUUM: that rewrites the whole file, so it runs only where the caller owns the file
// (nothing is in flight yet), is bounded by ConvertMaxBytes, needs the free disk it takes (VACUUM builds a copy
// and the WAL grows by the file's size) and is atomic: a crash leaves the old file, never a half-converted one.
//
// Nothing here is allowed to fail the caller. Every refusal (disk nearly full, file locked by a writer, file too
// large to convert) is a Result.Skipped reason that is logged; the file is simply left as it is.
package sqlreclaim

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/banbox/banexg/log"
	"github.com/shirou/gopsutil/v4/disk"
	"go.uber.org/zap"
	sqlite3 "modernc.org/sqlite/lib"
)

// The policy. The numbers are what a trading box can afford, not tuning knobs.
const (
	// SliceBytes bounds one incremental_vacuum step: about a millisecond of write lock (plus its commit), so a
	// fill that arrives meanwhile waits for one slice at most.
	SliceBytes = 1 << 20
	// SlicesPerRun bounds one maintenance run (64 MiB). A larger backlog continues in the next run, soon after
	// (RunAgainAfter), so a huge prune is spread over time instead of holding the writer.
	SlicesPerRun = 64
	// OpenSlices is the same bound at open, before trading starts (1 GiB).
	OpenSlices = 1024
	// MinFreeBytes and MinFreeShare: the freelist is worth giving back when it holds at least this much and at
	// least this share of the file. Below it the pages are reused by the next inserts anyway.
	MinFreeBytes = 4 << 20
	MinFreeShare = 0.10
	// WALLimitBytes is journal_size_limit: after a checkpoint the -wal file is cut back to this size, so one
	// large transaction does not leave a huge WAL behind for good.
	WALLimitBytes = 64 << 20
	// MinFreeDisk is the free space below which no reclaim runs: moving pages writes to the WAL first.
	MinFreeDisk = 64 << 20
	// ConvertMaxBytes is the largest file converted by a full VACUUM at open (it takes seconds per GiB).
	ConvertMaxBytes = 4 << 30
	// ConvertDiskFactor is the free space, in multiples of the file (plus WAL), that a conversion needs next to
	// the file: the VACUUM copy and the WAL it is written through (the temp directory needs 1.25 times the file).
	ConvertDiskFactor = 2.5
	// Every is the interval of the maintenance check; RunAgainAfter replaces it while a backlog remains.
	Every         = 10 * time.Minute
	RunAgainAfter = 2 * time.Second
	// busyTimeout is how long a slice waits for a lock held by someone else before the run is skipped.
	busyTimeout = 150 * time.Millisecond
	// convertBusyTimeout is the same for the conversion at open.
	convertBusyTimeout = 5 * time.Second
)

// Skip reasons of Result.Skipped.
const (
	SkipLowDisk    = "low_disk"
	SkipLocked     = "locked"
	SkipTooLarge   = "too_large_to_convert"
	SkipNoFreeInfo = "disk_space_unknown"
)

// OpenPragmas are the connection pragmas of every writable SQLite file of banbot, to be placed FIRST among the
// `_pragma` values of the DSN: auto_vacuum must be set before the file gets its first table, so a file created by
// this connection is born incremental; journal_size_limit bounds the WAL that survives a checkpoint.
func OpenPragmas() []string {
	return []string{"auto_vacuum(2)", fmt.Sprintf("journal_size_limit(%d)", WALLimitBytes)}
}

// Stats is the page accounting of a file.
type Stats struct {
	PageSize, PageCount, FreeCount int64
	AutoVacuum                     int64 // 0 none, 1 full, 2 incremental
	WALBytes                       int64
	WAL                            bool
}

// FileBytes is the size of the database file.
func (s Stats) FileBytes() int64 { return s.PageSize * s.PageCount }

// FreeBytes is what the freelist holds.
func (s Stats) FreeBytes() int64 { return s.PageSize * s.FreeCount }

// Worth reports whether the freelist is large enough to be given back.
func (s Stats) Worth() bool {
	free := s.FreeBytes()
	return free >= MinFreeBytes && float64(free) >= MinFreeShare*float64(s.FileBytes())
}

// Options carries what the policy cannot find out itself. The zero value is usable except for Path.
type Options struct {
	// Path is the database file (its -wal sibling and its disk are measured from it).
	Path string
	// Name labels log lines (the account store, a trade database).
	Name string
	// FreeDisk reports the free bytes of the volume of dir. Default: the operating system's answer.
	FreeDisk func(dir string) (uint64, error)
	// ConvertMaxBytes overrides the size limit of a conversion (tests).
	ConvertMaxBytes int64
	// SliceBytes overrides the slice size (tests).
	SliceBytes int64
	// OnSlice observes every incremental_vacuum step (tests).
	OnSlice func(pages int64)
}

// Result says what a call did. Skipped is empty when the call did what it set out to.
type Result struct {
	Before, After Stats
	Converted     bool
	Slices        int
	Freed         int64 // bytes of the file given back
	WALTruncated  bool
	// More reports that a freelist worth giving back remains: the caller schedules another run soon.
	More    bool
	Skipped string
}

func (o *Options) free(dir string) (uint64, error) {
	if o.FreeDisk != nil {
		return o.FreeDisk(dir)
	}
	u, err := disk.Usage(dir)
	if err != nil {
		return 0, err
	}
	return u.Free, nil
}

func (o *Options) sliceBytes() int64 {
	if o.SliceBytes > 0 {
		return o.SliceBytes
	}
	return SliceBytes
}

func (o *Options) label() string {
	if o.Name != "" {
		return o.Name
	}
	return filepath.Base(o.Path)
}

// ReadStats reads the page accounting of db (reads only: nothing is written).
func ReadStats(ctx context.Context, db *sql.DB, path string) (Stats, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return Stats{}, err
	}
	defer conn.Close()
	return readStats(ctx, conn, path)
}

func readStats(ctx context.Context, conn *sql.Conn, path string) (Stats, error) {
	var s Stats
	for pragma, dst := range map[string]*int64{"page_size": &s.PageSize, "page_count": &s.PageCount, "freelist_count": &s.FreeCount, "auto_vacuum": &s.AutoVacuum} {
		if err := conn.QueryRowContext(ctx, "PRAGMA "+pragma).Scan(dst); err != nil {
			return s, err
		}
	}
	var mode string
	if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return s, err
	}
	s.WAL = strings.EqualFold(mode, "wal")
	if info, err := os.Stat(path + "-wal"); err == nil {
		s.WALBytes = info.Size()
	}
	return s, nil
}

// Prepare is the policy at open. A file of an older build is converted to incremental auto-vacuum (once, when
// allowed), then whatever the freelist holds is given back up to OpenSlices. The caller owns the file: nothing is
// in flight, and no other connection of this process writes. It never fails: the outcome is the Result.
func Prepare(ctx context.Context, db *sql.DB, o Options) Result {
	var r Result
	conn, err := db.Conn(ctx)
	if err != nil {
		r.Skipped = err.Error()
		return log0(o, r)
	}
	st, err := readStats(ctx, conn, o.Path)
	conn.Close()
	if err != nil {
		r.Skipped = err.Error()
		return log0(o, r)
	}
	r.Before = st
	if st.AutoVacuum != 2 {
		if reason := o.convertBlock(st); reason != "" {
			r.Skipped = reason
		} else if err := convert(ctx, db, &o); err != nil {
			r.Skipped = skipReason(err)
		} else {
			r.Converted = true
		}
	}
	run := o.run(ctx, db, OpenSlices)
	run.Before, run.Converted = r.Before, r.Converted
	if r.Converted && !run.WALTruncated {
		// the VACUUM went through the WAL: only a checkpoint cuts the main file and the WAL down to the new size
		o.truncateWAL(ctx, db, &run)
	}
	if run.Skipped == "" {
		run.Skipped = r.Skipped
	}
	return log0(o, run)
}

// Drain is Run for a moment when nothing is in flight (right after a bulk prune at open): it keeps going, up to
// OpenSlices, instead of stopping at SlicesPerRun.
func Drain(ctx context.Context, db *sql.DB, o Options) Result {
	return log0(o, o.run(ctx, db, OpenSlices))
}

// Run gives back what the freelist holds, in slices, at most SlicesPerRun of them. It is the call after a prune
// and of the periodic check. It reads first and writes only when the freelist is worth it, so an idle file costs
// a few page-count reads and no write.
func Run(ctx context.Context, db *sql.DB, o Options) Result {
	return log0(o, o.run(ctx, db, SlicesPerRun))
}

func (o *Options) run(ctx context.Context, db *sql.DB, maxSlices int) Result {
	var r Result
	st, err := ReadStats(ctx, db, o.Path)
	if err != nil {
		r.Skipped = skipReason(err)
		return r
	}
	r.Before, r.After = st, st
	if st.AutoVacuum != 2 || !st.Worth() {
		if st.WAL && st.WALBytes > 2*WALLimitBytes {
			o.truncateWAL(ctx, db, &r)
		}
		return r
	}
	dir := filepath.Dir(o.Path)
	free, err := o.free(dir)
	switch {
	case err != nil:
		r.Skipped = SkipNoFreeInfo
		return r
	case free < MinFreeDisk:
		r.Skipped = SkipLowDisk
		return r
	}
	step := o.sliceBytes() / max(st.PageSize, 1)
	if step < 1 {
		step = 1
	}
	for r.Slices < maxSlices && ctx.Err() == nil {
		freed, more, err := o.slice(ctx, db, step)
		if err != nil {
			r.Skipped = skipReason(err)
			break
		}
		r.Slices++
		r.Freed += freed
		r.More = more
		if !more {
			break
		}
	}
	if r.Skipped == "" && ctx.Err() == nil && r.Slices > 0 {
		o.truncateWAL(ctx, db, &r)
	}
	if after, err := ReadStats(ctx, db, o.Path); err == nil {
		r.After = after
		r.More = r.More && after.Worth() && r.Skipped == ""
	}
	return r
}

// slice runs one incremental_vacuum(step) on a checkout of its own, so writers queued behind it get the
// connection before the next slice, and reports the bytes given back and whether the freelist still holds pages.
func (o *Options) slice(ctx context.Context, db *sql.DB, step int64) (freed int64, more bool, err error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, false, err
	}
	defer conn.Close()
	restore, err := shortBusy(ctx, conn, busyTimeout)
	if err != nil {
		return 0, false, err
	}
	defer restore()
	var pageSize, before, after int64
	for _, q := range []struct {
		pragma string
		dst    *int64
	}{{"page_size", &pageSize}, {"freelist_count", &before}} {
		if err = conn.QueryRowContext(ctx, "PRAGMA "+q.pragma).Scan(q.dst); err != nil {
			return 0, false, err
		}
	}
	if o.OnSlice != nil {
		o.OnSlice(min(step, before))
	}
	if _, err = conn.ExecContext(ctx, fmt.Sprintf("PRAGMA incremental_vacuum(%d)", step)); err != nil {
		return 0, false, err
	}
	if err = conn.QueryRowContext(ctx, "PRAGMA freelist_count").Scan(&after); err != nil {
		return 0, false, err
	}
	return (before - after) * pageSize, after > 0, nil
}

// truncateWAL checkpoints the WAL and cuts the file to zero, waiting at most busyTimeout for readers.
func (o *Options) truncateWAL(ctx context.Context, db *sql.DB, r *Result) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return
	}
	defer conn.Close()
	restore, err := shortBusy(ctx, conn, busyTimeout)
	if err != nil {
		return
	}
	defer restore()
	var busy, logFrames, done int64
	if err := conn.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &logFrames, &done); err == nil && busy == 0 {
		r.WALTruncated = true
		if info, e := os.Stat(o.Path + "-wal"); e == nil {
			r.After.WALBytes = info.Size()
		}
	}
}

// convertBlock names why a file may not be converted now ("" when it may).
func (o *Options) convertBlock(st Stats) string {
	limit := o.ConvertMaxBytes
	if limit <= 0 {
		limit = ConvertMaxBytes
	}
	size := st.FileBytes()
	if size > limit {
		return SkipTooLarge
	}
	if size == 0 {
		return ""
	}
	need := uint64(ConvertDiskFactor * float64(size+st.WALBytes))
	for dir, want := range map[string]uint64{filepath.Dir(o.Path): need + MinFreeDisk, os.TempDir(): uint64(1.25*float64(size)) + MinFreeDisk} {
		free, err := o.free(dir)
		if err != nil {
			return SkipNoFreeInfo
		}
		if free < want {
			return SkipLowDisk
		}
	}
	return ""
}

// convert rewrites the file in incremental auto-vacuum mode. VACUUM is one transaction: a crash or a failure
// leaves the file as it was.
func convert(ctx context.Context, db *sql.DB, o *Options) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	restore, err := shortBusy(ctx, conn, convertBusyTimeout)
	if err != nil {
		return err
	}
	defer restore()
	if _, err = conn.ExecContext(ctx, "PRAGMA auto_vacuum=2"); err != nil {
		return err
	}
	if _, err = conn.ExecContext(ctx, "VACUUM"); err != nil {
		return err
	}
	var mode int64
	if err = conn.QueryRowContext(ctx, "PRAGMA auto_vacuum").Scan(&mode); err != nil {
		return err
	}
	if mode != 2 {
		return fmt.Errorf("reclaim: %s stayed in auto_vacuum mode %d after VACUUM", o.label(), mode)
	}
	return nil
}

// shortBusy sets the busy timeout of one connection and returns the function that puts the old value back (the
// connection returns to the pool and must not keep the short wait).
func shortBusy(ctx context.Context, conn *sql.Conn, d time.Duration) (restore func(), err error) {
	var old int64
	if err = conn.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&old); err != nil {
		return nil, err
	}
	if _, err = conn.ExecContext(ctx, fmt.Sprintf("PRAGMA busy_timeout=%d", d.Milliseconds())); err != nil {
		return nil, err
	}
	return func() {
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), fmt.Sprintf("PRAGMA busy_timeout=%d", old))
	}, nil
}

type errorCoder interface{ Code() int }

// skipReason turns a failure into the reason that is logged: a lock held elsewhere is "locked", the rest is
// the error text.
func skipReason(err error) string {
	var coder errorCoder
	if errors.As(err, &coder) {
		switch coder.Code() & 0xff {
		case sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED:
			return SkipLocked
		case sqlite3.SQLITE_FULL:
			return SkipLowDisk
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return "canceled"
	}
	return err.Error()
}

func log0(o Options, r Result) Result {
	fields := []zap.Field{zap.String("db", o.label()), zap.Int("slices", r.Slices), zap.Int64("freed_bytes", r.Freed),
		zap.Bool("converted", r.Converted), zap.Bool("wal_truncated", r.WALTruncated), zap.Int64("file_bytes", r.After.FileBytes())}
	switch {
	case r.Skipped == SkipLocked:
		log.Debug("sqlite space reclaim skipped", append(fields, zap.String("reason", r.Skipped))...) // someone else is writing: next run
	case r.Skipped != "":
		log.Warn("sqlite space reclaim skipped", append(fields, zap.String("reason", r.Skipped), zap.Int64("free_bytes", r.Before.FreeBytes()))...)
	case r.Converted || r.Freed > 0:
		log.Info("sqlite space reclaimed", fields...)
	}
	return r
}

// Maintain runs the periodic check of one file until ctx ends: every Every it calls Run, and while a backlog
// remains it calls again after RunAgainAfter. It writes nothing for a file with nothing to give back.
func Maintain(ctx context.Context, db func() *sql.DB, o Options) {
	wait := Every
	for {
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		d := db()
		if d == nil {
			return
		}
		wait = Every
		if r := Run(ctx, d, o); r.More {
			wait = RunAgainAfter
		}
	}
}
