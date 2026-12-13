package storage

import (
	"context"
	"errors"
	"fmt"

	"math/rand"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// TableCompactMeta describes one append-only metadata table maintained by the
// background compact worker.
type TableCompactMeta struct {
	LatestByKeys     string
	SelectCols       string
	PartitionBy      string
	DedupKeys        string
	CheckInterval    time.Duration
	FullScanInterval time.Duration
	StartupDelay     time.Duration
	MinPendingRows   int64
}

// spec is the part of the metadata that shapes the rewrite SQL.
func (m *TableCompactMeta) spec() qdbx.CompactSpec {
	return qdbx.CompactSpec{LatestByKeys: m.LatestByKeys, SelectCols: m.SelectCols, PartitionBy: m.PartitionBy, DedupKeys: m.DedupKeys}
}

// compactTables is the compact metadata by table, built on first use and read-only afterwards.
var compactTables = sync.OnceValue(func() map[string]*TableCompactMeta {
	return map[string]*TableCompactMeta{
		"sranges_q": {
			LatestByKeys:     "sid, tbl, timeframe, start_ms",
			SelectCols:       "sid, ts, tbl, timeframe, start_ms, stop_ms, has_data",
			PartitionBy:      "MONTH",
			DedupKeys:        "sid, tbl, timeframe, start_ms, ts",
			CheckInterval:    30 * time.Minute,
			FullScanInterval: 2 * time.Hour,
			StartupDelay:     30 * time.Second,
			MinPendingRows:   256,
		},
		"kline_un_q": {
			LatestByKeys:     "sid, timeframe",
			SelectCols:       "sid, timeframe, ts, bar_ts, stop_ms, expire_ms, open, high, low, close, volume, quote, buy_volume, trade_num",
			PartitionBy:      "MONTH",
			DedupKeys:        "sid, timeframe, ts",
			CheckInterval:    time.Hour,
			FullScanInterval: 4 * time.Hour,
			StartupDelay:     time.Minute,
			MinPendingRows:   128,
		},
		"ins_kline_q": {
			LatestByKeys:     "sid, timeframe",
			SelectCols:       "sid, timeframe, ts, start_ms, stop_ms",
			PartitionBy:      "DAY",
			DedupKeys:        "sid, timeframe, ts",
			CheckInterval:    2 * time.Hour,
			FullScanInterval: 6 * time.Hour,
			StartupDelay:     90 * time.Second,
			MinPendingRows:   128,
		},
		"calendar_day_q": {
			LatestByKeys:     "calendar_id, trading_day",
			SelectCols:       "ts, calendar_id, trading_day, sessions, half_day",
			PartitionBy:      "YEAR",
			DedupKeys:        "calendar_id, trading_day, ts",
			CheckInterval:    6 * time.Hour,
			FullScanInterval: 24 * time.Hour,
			StartupDelay:     130 * time.Second,
			MinPendingRows:   256,
		},
		"calendar_cov_q": {
			LatestByKeys:     "calendar_id",
			SelectCols:       "ts, calendar_id, tz, from_day, to_day, source, template, updated_ms",
			PartitionBy:      "YEAR",
			DedupKeys:        "calendar_id, ts",
			CheckInterval:    12 * time.Hour,
			FullScanInterval: 24 * time.Hour,
			StartupDelay:     140 * time.Second,
			MinPendingRows:   32,
		},
		"adj_factors_q": {
			LatestByKeys:     "sid, sub_id, start_ms",
			SelectCols:       "ts, sid, sub_id, start_ms, factor, share",
			PartitionBy:      "MONTH",
			DedupKeys:        "sid, sub_id, start_ms, ts",
			CheckInterval:    12 * time.Hour,
			FullScanInterval: 24 * time.Hour,
			StartupDelay:     150 * time.Second,
			MinPendingRows:   128,
		},
	}
})

// CompactMeta returns the compact metadata of table, nil when the table is not compacted.
func CompactMeta(table string) *TableCompactMeta { return compactTables()[table] }

var CompactTableOrder = []string{
	"sranges_q",
	"kline_un_q",
	"ins_kline_q",
	"calendar_day_q",
	"calendar_cov_q",
	"adj_factors_q",
}

// versionedMetaTables are the append-only metadata tables that share the metadata version highwater and the
// process write lease of the compact tables but are never compacted: their old versions are history.
var VersionedMetaTables = map[string]bool{"membership_q": true, "membership_sync_q": true, InstrumentTableQ: true, AliasTableQ: true, NameTableQ: true, CorpActionTableQ: true}

// isVersionedTable reports whether table is written with reserved metadata versions (compacted or not).
func IsVersionedTable(table string) bool {
	return CompactMeta(table) != nil || VersionedMetaTables[table]
}

const (
	compactRatioThresh = 0.35
	compactMinRows     = 500
)

type tableCompactState struct {
	pendingRows     int64
	lastScannedRows int64
	hasScannedRows  bool
	baselinePending bool
	inFlight        bool
	nextCheckAt     time.Time
	lastCheckAt     time.Time
	lastFullScanAt  time.Time
	lastCompactAt   time.Time
}

type compactState struct {
	mu     sync.Mutex
	tables map[string]*tableCompactState
}

// compactWorker is the background maintenance goroutine of one storage.
type compactWorker struct {
	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

// stateOf returns the (created on demand) maintenance state of a table. The caller holds c.mu.
func (c *compactState) stateOf(table string, baselinePending bool) *tableCompactState {
	state := c.tables[table]
	if state == nil {
		if c.tables == nil {
			c.tables = make(map[string]*tableCompactState)
		}
		state = &tableCompactState{baselinePending: baselinePending}
		c.tables[table] = state
	}
	return state
}

func logLockReleaseErr(table string) func(error) {
	return func(err error) {
		log.Error("release table process lock failed", zap.String("table", table), zap.Error(err))
	}
}

// lockCompactTableRead makes ordinary reads and writes wait while a compacted table is being replaced. Callers
// hold the returned guard for the full logical operation, not just one SQL statement. Outside QuestDB, and for
// tables that are never compacted, it is a no-op.
func (s *Storage) LockCompactTableRead(ctx context.Context, table string) (func(), error) {
	if !s.QuestDB {
		return func() {}, nil
	}
	if CompactMeta(table) == nil {
		return func() {}, nil
	}
	return s.TableLocks().Read(ctx, table, logLockReleaseErr(table))
}

// lockTableRead coordinates all logical access to a QuestDB table with its replacement, for any table.
func (s *Storage) LockTableRead(ctx context.Context, table string) (func(), error) {
	if !s.QuestDB {
		return func() {}, nil
	}
	return s.TableLocks().Read(ctx, table, logLockReleaseErr(table))
}

// tryLockTableWrite takes the exclusive lease and lock of a QuestDB table without waiting for another process.
func (s *Storage) TryLockTableWrite(table string) (func(), bool, error) {
	if !s.QuestDB {
		return func() {}, true, nil
	}
	return s.TableLocks().TryWrite(table, logLockReleaseErr(table))
}

// lockVersionedTableProcess serializes a metadata writer with table replacement and other processes: it takes
// the exclusive lease of table at root (the allocator's shared coordination root for SID-carrying tables). The
// in-process table lock stays shared because the writer appends a new WAL version rather than replacing the table.
func (s *Storage) LockVersionedTableProcess(ctx context.Context, table, root string) (func() error, error) {
	if !s.QuestDB || !IsVersionedTable(table) {
		return func() error { return nil }, nil
	}
	return s.TableLocks().ReadExclusiveProcessAt(ctx, root, table)
}

func (s *Storage) lockAllCompactTablesRead(ctx context.Context) (func(), error) {
	unlocks := make([]func(), 0, len(CompactTableOrder))
	for _, table := range CompactTableOrder {
		unlock, err := s.LockCompactTableRead(ctx, table)
		if err != nil {
			for i := len(unlocks) - 1; i >= 0; i-- {
				unlocks[i]()
			}
			return nil, err
		}
		unlocks = append(unlocks, unlock)
	}
	return func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
	}, nil
}

// MarkTableForCompact records append-only versions created since the last expensive check. It never queries
// QuestDB and is safe on hot write paths.
func (q *Queries) MarkTableForCompact(table string, rows int) {
	q.Store.markTableForCompact(table, rows)
}

func (s *Storage) markTableForCompact(table string, rows int) {
	if !s.QuestDB {
		return
	}
	if CompactMeta(table) == nil || rows <= 0 {
		return
	}
	s.cpt.mu.Lock()
	s.cpt.stateOf(table, true).pendingRows += int64(rows)
	s.cpt.mu.Unlock()
}

// StartCompactWorker starts the background compaction of the append-only QuestDB metadata tables. It is a no-op
// on other backends; Close stops it.
func (s *Storage) StartCompactWorker(ctx context.Context) {
	if !s.QuestDB || s.pool == nil || s.ReadOnly() {
		return
	}
	s.startCompactWorker(ctx, s.pool)
}

func (s *Storage) startCompactWorker(ctx context.Context, db compactDB) {
	s.StopCompactWorker()

	now := time.Now()
	s.cpt.mu.Lock()
	for _, table := range CompactTableOrder {
		meta := CompactMeta(table)
		tableState := s.cpt.stateOf(table, false)
		tableState.baselinePending = true
		tableState.inFlight = false
		tableState.nextCheckAt = now.Add(meta.StartupDelay)
	}
	s.cpt.mu.Unlock()

	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	s.workers.mu.Lock()
	s.workers.cancel, s.workers.done = cancel, done
	s.workers.mu.Unlock()

	tick := s.compactWorkerTick()
	goroutine.Go(ctx, "storage.Storage.startCompactWorker", func() {
		defer close(done)
		ticker := time.NewTicker(tick)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				s.runCompactMaintenance(ctx, db, now)
			}
		}
	})
}

// StopCompactWorker stops the compact worker and waits for its current round to end.
func (s *Storage) StopCompactWorker() {
	s.workers.mu.Lock()
	cancel, done := s.workers.cancel, s.workers.done
	s.workers.cancel, s.workers.done = nil, nil
	s.workers.mu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	if done != nil {
		<-done
	}
}

type compactCheckClaim struct {
	checkAt     time.Time
	baseline    bool
	pendingRows int64
}

func (c *compactState) claimCheck(table string, meta *TableCompactMeta, now time.Time) (compactCheckClaim, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	state := c.stateOf(table, true)
	if state.inFlight || now.Before(state.nextCheckAt) {
		return compactCheckClaim{}, false
	}
	state.inFlight = true
	state.lastCheckAt = now
	state.nextCheckAt = now.Add(meta.CheckInterval)
	return compactCheckClaim{checkAt: now, baseline: state.baselinePending, pendingRows: state.pendingRows}, true
}

func (c *compactState) finishCheck(table string, claim compactCheckClaim, checked bool, scannedRows int64, compacted bool, retrySoon bool, retryDelay time.Duration) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	state := c.tables[table]
	if state == nil {
		return
	}
	state.inFlight = false
	if retrySoon {
		state.nextCheckAt = now.Add(retryDelay)
	}
	if !checked {
		return
	}
	state.baselinePending = false
	state.lastScannedRows = scannedRows
	state.hasScannedRows = true
	state.lastFullScanAt = now
	state.pendingRows = max(int64(0), state.pendingRows-claim.pendingRows)
	if compacted {
		state.lastCompactAt = now
	}
}

func (s *Storage) runCompactMaintenance(ctx context.Context, db compactDB, now time.Time) {
	for _, table := range CompactTableOrder {
		if ctx.Err() != nil {
			return
		}
		meta := CompactMeta(table)
		claim, ok := s.cpt.claimCheck(table, meta, now)
		if !ok {
			continue
		}
		checked, scannedRows, compacted, retrySoon, err := s.maintainCompactTable(ctx, db, table, meta, claim)
		s.cpt.finishCheck(table, claim, checked, scannedRows, compacted, retrySoon, max(s.compactWorkerTick(), time.Second))
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Warn("compact_check failed", zap.String("table", table), zap.Error(err))
		}
	}
}

type compactDB interface {
	qdbx.SwapDB
}

type compactTableMetrics struct {
	rowCount    *int64
	pendingRows *int64
	walTxn      *int64
	tableTxn    *int64
	suspended   bool
}

func queryCompactTableMetrics(ctx context.Context, db compactDB, table string) (compactTableMetrics, error) {
	var metrics compactTableMetrics
	err := db.QueryRow(ctx, `SELECT table_row_count, wal_pending_row_count, wal_txn, table_txn, table_suspended
FROM tables() WHERE table_name = $1`, table).Scan(
		&metrics.rowCount,
		&metrics.pendingRows,
		&metrics.walTxn,
		&metrics.tableTxn,
		&metrics.suspended,
	)
	return metrics, err
}

func (m compactTableMetrics) walApplied() bool {
	if m.suspended {
		return false
	}
	if m.pendingRows != nil && *m.pendingRows > 0 {
		return false
	}
	return m.walTxn == nil || m.tableTxn == nil || *m.walTxn <= *m.tableTxn
}

func (s *Storage) maintainCompactTable(ctx context.Context, db compactDB, table string, meta *TableCompactMeta, claim compactCheckClaim) (bool, int64, bool, bool, error) {
	if err := s.reconcileCompactRewriteBeforeMaintenance(ctx, db, table); err != nil {
		return false, 0, false, true, err
	}
	metrics, err := queryCompactTableMetrics(ctx, db, table)
	if err != nil {
		return false, 0, false, true, err
	}
	if !metrics.walApplied() {
		return false, 0, false, true, nil
	}

	s.cpt.mu.Lock()
	state := s.cpt.tables[table]
	lastScannedRows := int64(0)
	hasScannedRows := false
	lastFullScanAt := time.Time{}
	if state != nil {
		lastScannedRows = state.lastScannedRows
		hasScannedRows = state.hasScannedRows
		lastFullScanAt = state.lastFullScanAt
	}
	s.cpt.mu.Unlock()

	fullScanDue := claim.baseline || lastFullScanAt.IsZero() || !claim.checkAt.Before(lastFullScanAt.Add(meta.FullScanInterval))
	if !fullScanDue && claim.pendingRows < meta.MinPendingRows && metrics.rowCount != nil && *metrics.rowCount < compactMinRows {
		return false, lastScannedRows, false, false, nil
	}
	rowDeltaSmall := metrics.rowCount != nil && hasScannedRows && absInt64(*metrics.rowCount-lastScannedRows) < meta.MinPendingRows
	if !fullScanDue && claim.pendingRows < meta.MinPendingRows && rowDeltaSmall {
		return false, lastScannedRows, false, false, nil
	}

	totalRows, validRows, needed, err := queryCompactStats(ctx, db, table, meta)
	if err != nil {
		return false, 0, false, true, err
	}
	if !needed {
		return true, totalRows, false, false, nil
	}

	releaseTable, acquired, err := s.TableLocks().TryExclusive(table)
	if err != nil {
		return false, 0, false, true, err
	}
	if !acquired {
		return false, 0, false, true, nil
	}
	defer func() {
		if err := releaseTable(); err != nil {
			log.Warn("release compact process lock failed", zap.String("table", table), zap.Error(err))
		}
	}()

	sourceTxn, err := s.WaitForCompactWalApplied(ctx, db, table)
	if err != nil {
		return false, 0, false, true, err
	}
	totalRows, validRows, needed, err = queryCompactStats(ctx, db, table, meta)
	if err != nil {
		return false, 0, false, true, err
	}
	if !needed {
		return true, totalRows, false, false, nil
	}
	stableTxn, err := s.WaitForCompactWalApplied(ctx, db, table)
	if err != nil {
		return false, 0, false, true, err
	}
	if stableTxn != sourceTxn {
		return false, 0, false, true, fmt.Errorf("source table changed while compact snapshot was prepared: table=%s before_txn=%d after_txn=%d", table, sourceTxn, stableTxn)
	}
	if err := s.execCompactLocked(ctx, db, table, meta, totalRows, validRows, stableTxn); err != nil {
		return false, 0, false, true, err
	}
	return true, validRows, true, false, nil
}

func (s *Storage) reconcileCompactRewriteBeforeMaintenance(ctx context.Context, db compactDB, table string) error {
	swapper := s.swapper()
	intent, err := swapper.Intents.Load(table)
	if err != nil || intent == nil {
		return err
	}
	release, err := s.TableLocks().Exclusive(ctx, table)
	if err != nil {
		return err
	}
	defer func() {
		if err := release(); err != nil {
			log.Warn("release rewrite recovery process lock failed", zap.String("table", table), zap.Error(err))
		}
	}()
	return swapper.Reconcile(ctx, db, table)
}

func absInt64(value int64) int64 {
	if value < 0 {
		return -value
	}
	return value
}

func queryCompactStats(ctx context.Context, db compactDB, table string, meta *TableCompactMeta) (int64, int64, bool, error) {
	totalRows, err := queryCompactRowCount(ctx, db, table)
	if err != nil {
		return 0, 0, false, err
	}
	if totalRows < compactMinRows {
		return totalRows, totalRows, false, nil
	}
	validSQL := fmt.Sprintf(`SELECT count(*) FROM (
  SELECT * FROM %s LATEST BY %s
) WHERE coalesce(%s, false) = false`, QuoteIdent(table), meta.LatestByKeys, QuoteIdent("is_deleted"))
	var validRows int64
	if err := db.QueryRow(ctx, validSQL).Scan(&validRows); err != nil {
		return 0, 0, false, err
	}
	ratio := float64(validRows) / float64(totalRows)
	return totalRows, validRows, ratio < compactRatioThresh, nil
}

func QueryCompactWalFallback(ctx context.Context, db compactDB, table string) (int64, bool, bool, error) {
	var sequencerTxn, writerTxn int64
	var suspended bool
	err := db.QueryRow(ctx, `SELECT sequencerTxn, writerTxn, suspended
FROM wal_tables() WHERE name = $1`, table).Scan(&sequencerTxn, &writerTxn, &suspended)
	if err != nil {
		return 0, false, false, err
	}
	return sequencerTxn, !suspended && writerTxn == sequencerTxn, suspended, nil
}

func compactWalApplied(ctx context.Context, db compactDB, table string) (int64, bool, bool, error) {
	metrics, err := queryCompactTableMetrics(ctx, db, table)
	if err != nil {
		return 0, false, false, err
	}
	if metrics.walTxn == nil || metrics.tableTxn == nil {
		return QueryCompactWalFallback(ctx, db, table)
	}
	return *metrics.walTxn, metrics.walApplied(), metrics.suspended, nil
}

func (s *Storage) WaitForCompactWalApplied(ctx context.Context, db compactDB, table string) (int64, error) {
	if err := s.swapper().Reconcile(ctx, db, table); err != nil {
		return 0, fmt.Errorf("reconcile interrupted rewrite before WAL check: %w", err)
	}
	vis := s.Visibility()
	var walTxn int64
	ok, err := vis.Wait(ctx, vis.Verify(), func() (bool, error) {
		observedTxn, applied, suspended, err := compactWalApplied(ctx, db, table)
		if err != nil {
			return false, err
		}
		walTxn = observedTxn
		if applied {
			return true, nil
		}
		if suspended {
			return false, fmt.Errorf("source WAL table is suspended: %s", table)
		}
		return false, nil
	})
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, fmt.Errorf("source WAL not fully applied before compact timeout: table=%s timeout=%s", table, vis.Verify().Timeout)
	}
	return walTxn, nil
}

func queryCompactRowCount(ctx context.Context, db compactDB, table string) (int64, error) {
	var count int64
	err := db.QueryRow(ctx, fmt.Sprintf("SELECT count(*) FROM %s", table)).Scan(&count)
	return count, err
}

func (s *Storage) WaitCompactVisibleCount(ctx context.Context, db compactDB, table string, expected int64) (int64, error) {
	vis := s.Visibility()
	last, err := vis.WaitRows(ctx, db, vis.Verify(), qdbx.Probe{Table: table, Want: expected})
	if qdbx.IsTimeout(err) {
		return last, fmt.Errorf("new WAL table rows not fully visible before timeout: got=%d expected=%d timeout=%s", last, expected, vis.Verify().Timeout)
	}
	return last, err
}

func CompactTempTableName(table string) string {
	return fmt.Sprintf("%s_compact_%d_%06d", table, time.Now().UnixNano(), rand.Intn(1000000))
}

func CompactBackupTableName(table string) string {
	return fmt.Sprintf("%s_backup_%d_%06d", table, time.Now().UnixNano(), rand.Intn(1000000))
}

func (s *Storage) execCompactLocked(ctx context.Context, db compactDB, table string, meta *TableCompactMeta, beforeTotal, expectedRows, sourceTxn int64) error {
	start := time.Now()
	tmpTable := CompactTempTableName(table)
	backupTable := CompactBackupTableName(table)
	stableTxn, err := s.WaitForCompactWalApplied(ctx, db, table)
	if err != nil {
		return err
	}
	if stableTxn != sourceTxn {
		return fmt.Errorf("source table changed during compact: table=%s before_txn=%d after_txn=%d", table, sourceTxn, stableTxn)
	}
	spec := meta.spec()
	expected, err := qdbx.CaptureCompactSnapshot(ctx, db, table, &spec)
	if err != nil {
		return fmt.Errorf("capture compact source snapshot: %w", err)
	}
	if expected.RowCount != expectedRows {
		return fmt.Errorf("compact source snapshot changed before CTAS: table=%s got=%d want=%d", table, expected.RowCount, expectedRows)
	}
	stableTxn, err = s.WaitForCompactWalApplied(ctx, db, table)
	if err != nil {
		return err
	}
	if stableTxn != sourceTxn {
		return fmt.Errorf("source table changed during compact: table=%s before_txn=%d after_txn=%d", table, sourceTxn, stableTxn)
	}
	createSQL, err := qdbx.BuildCompactRewriteSQL(tmpTable, table, &spec, expected.Columns)
	if err != nil {
		return fmt.Errorf("build compact table: %w", err)
	}

	if _, err := db.Exec(ctx, createSQL); err != nil {
		cause := fmt.Errorf("create compact table: %w", err)
		return qdbx.CleanupFailure(ctx, db, tmpTable, cause)
	}
	vis := s.Visibility()
	newCount, err := s.WaitCompactVisibleCount(ctx, db, tmpTable, expected.RowCount)
	if err != nil {
		return qdbx.CleanupFailure(ctx, db, tmpTable, fmt.Errorf("verify compact table: %w", err))
	}
	if err := vis.VerifyCompactSnapshot(ctx, db, tmpTable, &spec, expected); err != nil {
		return qdbx.CleanupFailure(ctx, db, tmpTable, fmt.Errorf("verify compact snapshot: %w", err))
	}
	swapper := s.swapper()
	verified, err := swapper.Verify(ctx, db, qdbx.Plan{
		Source: table, Temp: tmpTable, Backup: backupTable, Label: "compact table",
		Expect: qdbx.CompactExpectation(spec, expected),
	})
	if err != nil {
		return err
	}
	if err := swapper.Replace(ctx, db, verified); err != nil {
		return err
	}
	log.Info("compact_done",
		zap.String("table", table),
		zap.Int64("before", beforeTotal),
		zap.Int64("after", newCount),
		zap.String("ratio", fmt.Sprintf("%.3f", float64(newCount)/float64(max(beforeTotal, 1)))),
		zap.Duration("elapsed", time.Since(start)))
	return nil
}
