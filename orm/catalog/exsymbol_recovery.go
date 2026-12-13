package catalog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
)

const exSymbolRecoveryVersion = 2

const (
	exSymbolRecoveryMarkerPrefix = "exsymbol-"
	exSymbolRecoveryMarkerSuffix = ".pending.json"

	// The shared ledger lives below the canonical storage lock root, rather
	// than below a runtime's recovery root. Its name and temporary-file prefix
	// stay outside readPendingExSymbolMarkers so the two durability domains do
	// not get mistaken for duplicate runtime markers.
	sidReservationLockName   = "exsymbol_sid"
	sidReservationMarkerName = "sid-reservation.pending.json"
	sidReservationTempPrefix = "sid-reservation-"
)

// exSymbolRecoveryRow is one pending instrument write: the full row (its JSON fields inline) and when it is
// written. Replaying it re-inserts exactly the same version.
type ExSymbolRecoveryRow struct {
	orm.Instrument
	WriteTS  time.Time `json:"write_ts,omitempty"`
	Inserted *bool     `json:"inserted,omitempty"`
}

type exSymbolRecoveryMarker struct {
	Version   int                   `json:"version"`
	CreatedAt time.Time             `json:"created_at"`
	Namespace string                `json:"namespace,omitempty"`
	Rows      []ExSymbolRecoveryRow `json:"rows"`
}

func pendingExSymbolRows(arg []*orm.Instrument, ids []int32) []ExSymbolRecoveryRow {
	rows := make([]ExSymbolRecoveryRow, len(arg))
	for i, item := range arg {
		rows[i] = ExSymbolRecoveryRow{Instrument: *item.Clone()}
		rows[i].ID = ids[i]
		rows[i].Normalize()
	}
	return rows
}

// BindExSymbolRecoveryDir binds durable recovery markers to one SymbolState.
// Recovery files contain Runtime identity, so their directory is state-owned
// rather than allocator-owned and may differ between sibling runtimes.
func BindExSymbolRecoveryDir(state *Catalog, dataDir string) error {
	if state == nil {
		return fmt.Errorf("cannot bind exsymbol recovery directory: symbol state is nil")
	}
	dataDir = filepath.Clean(strings.TrimSpace(dataDir))
	if dataDir == "" || dataDir == "." {
		return fmt.Errorf("cannot bind exsymbol recovery directory: data directory is not configured")
	}
	dataDir, err := filepath.Abs(dataDir)
	if err != nil {
		return fmt.Errorf("resolve exsymbol recovery directory: %w", err)
	}
	root := filepath.Join(dataDir, "recovery")
	state.recoveryMu.Lock()
	if current := state.recoveryRoot; current != "" && current != root {
		state.recoveryMu.Unlock()
		return fmt.Errorf("cannot rebind exsymbol recovery directory from %s to %s", current, root)
	}
	state.recoveryRoot = root
	state.recoveryMu.Unlock()
	allocator := state.SidAllocator()
	allocator.bindStorage(dataDir)
	allocator.registerRecoveryRoot(root)
	return nil
}

func storageIdentityDigest(identity string) string {
	digest := sha256.Sum256([]byte(strings.TrimSpace(identity)))
	return hex.EncodeToString(digest[:])
}

func exSymbolRecoveryRoot(state *Catalog) (string, error) {
	if state == nil {
		return "", fmt.Errorf("cannot persist exsymbol recovery marker: explicit symbol state is nil")
	}
	state.recoveryMu.RLock()
	root := state.recoveryRoot
	state.recoveryMu.RUnlock()
	if root == "" {
		return "", fmt.Errorf("cannot persist exsymbol recovery marker: explicit symbol state has no recovery directory")
	}
	state.SidAllocator().registerRecoveryRoot(root)
	return root, nil
}

func WritePendingExSymbolMarker(rs storage.RecoverySync, root string, rows []ExSymbolRecoveryRow) (string, error) {
	return writePendingExSymbolMarkerForNamespace(rs, root, "", rows)
}

func writePendingExSymbolMarkerForNamespace(rs storage.RecoverySync, root, namespace string, rows []ExSymbolRecoveryRow) (string, error) {
	marker := exSymbolRecoveryMarker{
		Version:   exSymbolRecoveryVersion,
		CreatedAt: time.Now().UTC(),
		Namespace: namespace,
		Rows:      rows,
	}
	return persistExSymbolRecoveryMarker(rs, root, "", marker)
}

// persistExSymbolRecoveryMarker publishes a marker atomically. A non-empty
// target updates an existing marker; the published file is intentionally kept
// when the final directory sync fails so recovery remains discoverable.
func persistExSymbolRecoveryMarker(rs storage.RecoverySync, root, target string, marker exSymbolRecoveryMarker) (string, error) {
	return persistExSymbolRecoveryMarkerWithTempPrefix(rs, root, target, marker,
		fmt.Sprintf("%s%d-", exSymbolRecoveryMarkerPrefix, os.Getpid()))
}

func persistExSymbolRecoveryMarkerWithTempPrefix(rs storage.RecoverySync, root, target string, marker exSymbolRecoveryMarker, tempPrefix string) (string, error) {
	if strings.TrimSpace(root) == "" {
		return "", fmt.Errorf("create exsymbol recovery directory: path is empty")
	}
	if !validExSymbolRecoveryMarker(marker) {
		return "", fmt.Errorf("validate exsymbol recovery marker: invalid marker")
	}
	if err := storage.EnsureExSymbolRecoveryDir(rs, root); err != nil {
		return "", err
	}
	payload, err := json.MarshalIndent(marker, "", "  ")
	if err != nil {
		return "", fmt.Errorf("encode exsymbol recovery marker: %w", err)
	}
	file, err := os.CreateTemp(root, fmt.Sprintf("%s%d-", tempPrefix, os.Getpid()))
	if err != nil {
		return "", fmt.Errorf("create exsymbol recovery marker: %w", err)
	}
	tmpPath := file.Name()
	writeErr := storage.WriteAndSyncExSymbolRecoveryFile(rs, file, payload)
	closeErr := file.Close()
	if writeErr != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("write exsymbol recovery marker: %w", writeErr)
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("close exsymbol recovery marker: %w", closeErr)
	}
	if target == "" {
		target = tmpPath + exSymbolRecoveryMarkerSuffix
	}
	if err := qdbx.PublishRecoveryFile(tmpPath, target); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("publish exsymbol recovery marker: %w", err)
	}
	if err := rs.Dir(root); err != nil {
		return target, fmt.Errorf("sync published exsymbol recovery marker directory %s: %w", root, err)
	}
	return target, nil
}

func readPendingExSymbolMarker(path string) (exSymbolRecoveryMarker, error) {
	payload, err := os.ReadFile(path)
	if err != nil {
		return exSymbolRecoveryMarker{}, fmt.Errorf("read exsymbol recovery marker %s: %w", path, err)
	}
	var marker exSymbolRecoveryMarker
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&marker); err != nil {
		return exSymbolRecoveryMarker{}, fmt.Errorf("decode exsymbol recovery marker %s: %w", path, err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return exSymbolRecoveryMarker{}, fmt.Errorf("decode exsymbol recovery marker %s: trailing JSON value", path)
		}
		return exSymbolRecoveryMarker{}, fmt.Errorf("decode exsymbol recovery marker %s: %w", path, err)
	}
	if !validExSymbolRecoveryMarker(marker) {
		return exSymbolRecoveryMarker{}, fmt.Errorf("invalid exsymbol recovery marker %s", path)
	}
	return marker, nil
}

type pendingExSymbolMarker struct {
	path   string
	marker exSymbolRecoveryMarker
}

// readPendingExSymbolMarkers fails closed for every recovery-looking entry.
// A leftover temp file means a process may have stopped between writing and
// publishing a marker, so allocation must stop until an operator resolves it.
func readPendingExSymbolMarkers(root string) ([]pendingExSymbolMarker, error) {
	entries, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read exsymbol recovery directory: %w", err)
	}
	markers := make([]pendingExSymbolMarker, 0, len(entries))
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), exSymbolRecoveryMarkerPrefix) {
			continue
		}
		path := filepath.Join(root, entry.Name())
		if !strings.HasSuffix(entry.Name(), exSymbolRecoveryMarkerSuffix) {
			return nil, fmt.Errorf("incomplete exsymbol recovery marker %s", path)
		}
		if !entry.Type().IsRegular() {
			return nil, fmt.Errorf("invalid exsymbol recovery marker %s: not a regular file", path)
		}
		marker, err := readPendingExSymbolMarker(path)
		if err != nil {
			return nil, err
		}
		markers = append(markers, pendingExSymbolMarker{path: path, marker: marker})
	}
	return markers, nil
}

// sidReservationRootForAllocator returns the same-host coordination root
// derived from storage identity. Runtime recovery markers remain durable under
// each runtime's recovery root; this root is only a compatibility fence for
// single-writer QuestDB deployments, never the cross-host SID authority.
func sidReservationRootForAllocator(allocator *SIDAllocator) string {
	if allocator == nil {
		return ""
	}
	if root := allocator.SharedReservationRoot(); root != "" {
		return root
	}
	namespace := strings.TrimSpace(allocator.Namespace())
	if namespace == "" {
		return ""
	}
	return storage.CompactProcessLockRootForIdentity(namespace)
}

// acquireLocalSIDReservationLease is the same-host fence for database test
// doubles and QuestDB deployments without a shared
// SID registry. It is deliberately same-host only; multi-writer QuestDB
// deployments must bind a SymbolSIDRegistry to the runtime allocator.
func acquireLocalSIDReservationLease(rs storage.RecoverySync, ctx context.Context, allocator *SIDAllocator, questDB bool) (func() error, error) {
	if questDB && (allocator == nil || strings.TrimSpace(allocator.Namespace()) == "") {
		return nil, errs.NewMsg(core.ErrBadConfig,
			"QuestDB SID allocation requires a canonical shared storage identity; configure database.url or storage namespace")
	}
	root := sidReservationRootForAllocator(allocator)
	if root == "" {
		if questDB {
			return nil, errs.NewMsg(core.ErrBadConfig,
				"QuestDB SID allocation requires a shared coordination root for the canonical storage identity")
		}
		return func() error { return nil }, nil
	}
	if err := storage.EnsureExSymbolRecoveryDir(rs, root); err != nil {
		return nil, fmt.Errorf("prepare SID reservation directory: %w", err)
	}
	// The lock root may have been created by an earlier process-lock open. Sync
	// its parent on every lease attempt so a prior failed directory sync cannot
	// silently become a durable lease boundary.
	if err := rs.Dir(filepath.Dir(root)); err != nil {
		return nil, fmt.Errorf("sync SID reservation directory parent %s: %w", filepath.Dir(root), err)
	}
	return qdbx.Lock(ctx, root, sidReservationLockName, qdbx.LockExclusive)
}

// acquireSIDReservationLease is kept for package-local compatibility tests.
// Registry-backed QuestDB writes use the shared database authority and do not
// use this local compatibility fence.
func acquireSIDReservationLease(rs storage.RecoverySync, ctx context.Context, allocator *SIDAllocator, questDB bool) (func() error, error) {
	return acquireLocalSIDReservationLease(rs, ctx, allocator, questDB)
}

// readSharedSIDReservationMarker reads the one durable pending ledger for a
// canonical storage namespace. The lock is acquired by the caller before this
// function is used for allocation or reconciliation.
func readSharedSIDReservationMarker(allocator *SIDAllocator) (string, exSymbolRecoveryMarker, error) {
	root := sidReservationRootForAllocator(allocator)
	if root == "" {
		return "", exSymbolRecoveryMarker{}, nil
	}
	namespace := strings.TrimSpace(allocator.Namespace())
	entries, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return "", exSymbolRecoveryMarker{}, nil
	}
	if err != nil {
		return "", exSymbolRecoveryMarker{}, fmt.Errorf("read shared SID reservation directory %s: %w", root, err)
	}
	var markerPath string
	var marker exSymbolRecoveryMarker
	for _, entry := range entries {
		name := entry.Name()
		if name != sidReservationMarkerName && strings.HasPrefix(name, "sid-reservation") {
			return "", exSymbolRecoveryMarker{}, fmt.Errorf("incomplete shared SID reservation marker %s", filepath.Join(root, name))
		}
		if name != sidReservationMarkerName {
			continue
		}
		path := filepath.Join(root, name)
		if !entry.Type().IsRegular() {
			return "", exSymbolRecoveryMarker{}, fmt.Errorf("invalid shared SID reservation marker %s: not a regular file", path)
		}
		marker, err = readPendingExSymbolMarker(path)
		if err != nil {
			return "", exSymbolRecoveryMarker{}, err
		}
		markerPath = path
	}
	if markerPath != "" {
		if namespace == "" || marker.Namespace != namespace {
			return "", exSymbolRecoveryMarker{}, fmt.Errorf("shared SID reservation marker %s belongs to storage namespace %q, current namespace is %q", markerPath, marker.Namespace, namespace)
		}
		return markerPath, marker, nil
	}
	return "", exSymbolRecoveryMarker{}, nil
}

func sharedSIDReservationRows(allocator *SIDAllocator) ([]ExSymbolRecoveryRow, error) {
	_, marker, err := readSharedSIDReservationMarker(allocator)
	if err != nil {
		return nil, err
	}
	if len(marker.Rows) == 0 {
		return nil, nil
	}
	reservations := make([]sidReservation, 0, len(marker.Rows))
	for _, row := range marker.Rows {
		reservations = append(reservations, sidReservation{
			key: orm.InstrumentKey(row.Scope, row.Symbol),
			id:  row.ID,
		})
	}
	if err := allocator.reservePendingSIDBatch(reservations); err != nil {
		return nil, fmt.Errorf("reserve shared SID reservation marker: %w", err)
	}
	return append([]ExSymbolRecoveryRow(nil), marker.Rows...), nil
}

// reconcileSharedSIDReservations promotes visible rows and removes the shared
// ledger only after every row has been verified. A visible SID with different
// metadata is a hard conflict: continuing could allocate another logical
// symbol against the same durable ID.
func reconcileSharedSIDReservations(ctx context.Context, q *storage.Queries, state *Catalog, allocator *SIDAllocator) error {
	path, marker, err := readSharedSIDReservationMarker(allocator)
	if err != nil {
		return err
	}
	if path == "" {
		return nil
	}
	if q == nil || q.DB == nil {
		return fmt.Errorf("reconcile shared SID reservation marker %s: database handle is nil", path)
	}
	reservations := make([]sidReservation, 0, len(marker.Rows))
	for _, row := range marker.Rows {
		reservations = append(reservations, sidReservation{
			key: orm.InstrumentKey(row.Scope, row.Symbol),
			id:  row.ID,
		})
	}
	if err := allocator.reservePendingSIDBatch(reservations); err != nil {
		return fmt.Errorf("reserve shared SID reservation marker: %w", err)
	}
	allVisible := true
	for _, expected := range marker.Rows {
		item, err := questInstrumentBySID(ctx, q, expected.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			allVisible = false
			continue
		}
		if err != nil {
			return fmt.Errorf("reconcile shared SID reservation marker %s sid %d: %w", path, expected.ID, err)
		}
		if !expected.matches(item) {
			return fmt.Errorf("reconcile shared SID reservation marker %s sid %d: metadata conflict", path, expected.ID)
		}
		if err := state.validateReservedSymbol(item); err != nil {
			return fmt.Errorf("reconcile shared SID reservation marker %s sid %d: %w", path, item.ID, err)
		}
		if err := state.cacheExSymbolChecked(item); err != nil {
			return fmt.Errorf("cache shared SID reservation marker %s sid %d: %w", path, item.ID, err)
		}
		if err := allocator.markSIDConfirmed(orm.InstrumentKey(item.Scope, item.Symbol), item.ID); err != nil {
			return fmt.Errorf("confirm shared SID reservation marker %s sid %d: %w", path, item.ID, err)
		}
	}
	if allVisible {
		if err := removePendingExSymbolMarker(q.RecoverySync(), path); err != nil {
			return fmt.Errorf("remove shared SID reservation marker %s: %w", path, err)
		}
	}
	return nil
}

func publishSharedSIDReservations(rs storage.RecoverySync, allocator *SIDAllocator, rows []ExSymbolRecoveryRow) (string, error) {
	if allocator == nil || len(rows) == 0 {
		return "", nil
	}
	root := sidReservationRootForAllocator(allocator)
	if root == "" {
		return "", nil
	}
	path, marker, err := readSharedSIDReservationMarker(allocator)
	if err != nil {
		return "", err
	}
	if path == "" {
		path = filepath.Join(root, sidReservationMarkerName)
		marker = exSymbolRecoveryMarker{
			Version:   exSymbolRecoveryVersion,
			CreatedAt: time.Now().UTC(),
			Namespace: strings.TrimSpace(allocator.Namespace()),
		}
	}
	merged, overlap, err := mergeExSymbolRecoveryRows(marker.Rows, rows)
	if err != nil {
		return "", fmt.Errorf("merge shared SID reservation marker: %w", err)
	}
	if overlap && sameExSymbolRecoveryRows(marker.Rows, merged) {
		if err := syncExistingExSymbolRecoveryFile(rs, path); err != nil {
			return path, fmt.Errorf("sync existing shared SID reservation marker %s: %w", path, err)
		}
		if err := rs.Dir(root); err != nil {
			return path, fmt.Errorf("sync existing shared SID reservation directory %s: %w", root, err)
		}
		return path, nil
	}
	marker.Rows = merged
	marker.Namespace = strings.TrimSpace(allocator.Namespace())
	marker.CreatedAt = time.Now().UTC()
	if !validExSymbolRecoveryMarker(marker) {
		return "", fmt.Errorf("validate shared SID reservation marker: invalid marker")
	}
	return persistExSymbolRecoveryMarkerWithTempPrefix(rs, root, path, marker,
		fmt.Sprintf("%s%d-", sidReservationTempPrefix, os.Getpid()))
}

// ClearSharedSIDReservations drops every pending row of the shared reservation ledger of allocator's storage
// namespace; a missing ledger is not an error. It is the manual reset of an interrupted run's leftovers.
func ClearSharedSIDReservations(rs storage.RecoverySync, allocator *SIDAllocator) error {
	_, marker, err := readSharedSIDReservationMarker(allocator)
	if err != nil {
		return fmt.Errorf("read shared SID reservation marker: %w", err)
	}
	if len(marker.Rows) == 0 {
		return nil
	}
	return removeSharedSIDReservations(rs, allocator, marker.Rows)
}

func removeSharedSIDReservations(rs storage.RecoverySync, allocator *SIDAllocator, rows []ExSymbolRecoveryRow) error {
	if allocator == nil || len(rows) == 0 || sidReservationRootForAllocator(allocator) == "" {
		return nil
	}
	path, marker, err := readSharedSIDReservationMarker(allocator)
	if err != nil {
		return err
	}
	if path == "" {
		return nil
	}
	requested := make(map[string]ExSymbolRecoveryRow, len(rows))
	for _, row := range rows {
		requested[orm.InstrumentKey(row.Scope, row.Symbol)] = row
	}
	remaining := make([]ExSymbolRecoveryRow, 0, len(marker.Rows))
	removed := 0
	for _, current := range marker.Rows {
		key := orm.InstrumentKey(current.Scope, current.Symbol)
		want, ok := requested[key]
		if !ok {
			remaining = append(remaining, current)
			continue
		}
		if !sameExSymbolRecoveryRow(current, want) {
			return fmt.Errorf("shared SID reservation marker %s has conflicting metadata for %s", path, key)
		}
		removed++
	}
	if removed == 0 {
		return fmt.Errorf("shared SID reservation marker %s does not contain requested rows", path)
	}
	if len(remaining) == 0 {
		return removePendingExSymbolMarker(rs, path)
	}
	marker.Rows = remaining
	marker.CreatedAt = time.Now().UTC()
	_, err = persistExSymbolRecoveryMarkerWithTempPrefix(rs, filepath.Dir(path), path, marker,
		fmt.Sprintf("%s%d-", sidReservationTempPrefix, os.Getpid()))
	return err
}

// pendingExSymbolMarkerSIDs returns the unresolved reservations published by
// this recovery root. The allocator is process/database scoped, while marker
// ownership is root scoped; callers use this distinction to reject a retry
// from a different root before it can issue a duplicate INSERT.
func pendingExSymbolMarkerSIDs(root, namespace string) (map[string]int32, error) {
	markers, err := readPendingExSymbolMarkers(root)
	if err != nil {
		return nil, err
	}
	result := make(map[string]int32)
	for _, pending := range markers {
		if pending.marker.Namespace != "" && pending.marker.Namespace != namespace {
			return nil, fmt.Errorf("exsymbol recovery marker %s belongs to storage namespace %q, current namespace is %q", pending.path, pending.marker.Namespace, namespace)
		}
		for _, row := range pending.marker.Rows {
			key := orm.InstrumentKey(row.Scope, row.Symbol)
			if current, ok := result[key]; ok && current != row.ID {
				return nil, fmt.Errorf("exsymbol recovery markers reserve logical symbol %s as both sid %d and sid %d", key, current, row.ID)
			}
			result[key] = row.ID
		}
	}
	return result, nil
}

func recoveryRootsForAllocator(allocator *SIDAllocator, current string) []string {
	roots := make([]string, 0, 1)
	seen := make(map[string]struct{})
	if allocator != nil {
		for _, root := range allocator.recoveryRootSnapshot() {
			if root == "" {
				continue
			}
			if _, ok := seen[root]; ok {
				continue
			}
			seen[root] = struct{}{}
			roots = append(roots, root)
		}
	}
	if current != "" {
		if _, ok := seen[current]; !ok {
			roots = append(roots, current)
		}
	}
	return roots
}

func findPendingExSymbolMarkerAcrossRoots(rs storage.RecoverySync, roots []string, namespace string, rows []ExSymbolRecoveryRow) (string, error) {
	for _, root := range roots {
		path, err := findPendingExSymbolMarker(rs, root, namespace, rows)
		if err != nil {
			return "", err
		}
		if path != "" {
			return path, nil
		}
	}
	return "", nil
}

// findPendingExSymbolMarker returns an existing marker only when it describes
// exactly the retry batch. Reusing it keeps an unresolved write idempotent and
// prevents repeated retries from accumulating duplicate markers.
func findPendingExSymbolMarker(rs storage.RecoverySync, root, namespace string, rows []ExSymbolRecoveryRow) (string, error) {
	markers, err := readPendingExSymbolMarkers(root)
	if err != nil {
		return "", err
	}
	selected := make([]bool, len(markers))
	primary := -1
	for i, pending := range markers {
		if pending.marker.Namespace == namespace && recoveryRowsOverlap(pending.marker.Rows, rows) {
			primary = i
			selected[i] = true
			break
		}
	}
	if primary < 0 {
		return "", nil
	}

	// Merge every transitively-overlapping marker. A retry can span two
	// earlier batches (for example A then B, retried as A+B); updating only one
	// file would leave duplicate rows and make reconciliation fail closed.
	merged := append([]ExSymbolRecoveryRow(nil), markers[primary].marker.Rows...)
	var mergeErr error
	merged, _, mergeErr = mergeExSymbolRecoveryRows(merged, rows)
	if mergeErr != nil {
		return "", fmt.Errorf("update exsymbol recovery marker %s: %w", markers[primary].path, mergeErr)
	}
	for {
		changed := false
		for i, pending := range markers {
			if selected[i] || pending.marker.Namespace != namespace {
				continue
			}
			candidate, overlap, err := mergeExSymbolRecoveryRows(merged, pending.marker.Rows)
			if err != nil {
				return "", fmt.Errorf("update exsymbol recovery marker %s: %w", pending.path, err)
			}
			if !overlap {
				continue
			}
			selected[i] = true
			merged = candidate
			changed = true
		}
		if !changed {
			break
		}
	}

	primaryMarker := markers[primary]
	if !sameExSymbolRecoveryRows(primaryMarker.marker.Rows, merged) {
		updated := primaryMarker.marker
		updated.Rows = merged
		if _, err := persistExSymbolRecoveryMarker(rs, filepath.Dir(primaryMarker.path), primaryMarker.path, updated); err != nil {
			return "", err
		}
	} else {
		if err := syncExistingExSymbolRecoveryFile(rs, primaryMarker.path); err != nil {
			return primaryMarker.path, fmt.Errorf("sync existing exsymbol recovery marker %s: %w", primaryMarker.path, err)
		}
		if err := rs.Dir(filepath.Dir(primaryMarker.path)); err != nil {
			return primaryMarker.path, fmt.Errorf("sync existing exsymbol recovery marker directory %s: %w", filepath.Dir(primaryMarker.path), err)
		}
	}
	for i, pending := range markers {
		if i == primary || !selected[i] {
			continue
		}
		if err := removePendingExSymbolMarker(rs, pending.path); err != nil {
			return "", err
		}
	}
	return primaryMarker.path, nil
}

func recoveryRowsOverlap(a, b []ExSymbolRecoveryRow) bool {
	keys := make(map[string]struct{}, len(a))
	sids := make(map[int32]struct{}, len(a))
	for _, row := range a {
		keys[orm.InstrumentKey(row.Scope, row.Symbol)] = struct{}{}
		sids[row.ID] = struct{}{}
	}
	for _, row := range b {
		if _, ok := keys[orm.InstrumentKey(row.Scope, row.Symbol)]; ok {
			return true
		}
		if _, ok := sids[row.ID]; ok {
			return true
		}
	}
	return false
}

func mergeExSymbolRecoveryRows(existing, requested []ExSymbolRecoveryRow) ([]ExSymbolRecoveryRow, bool, error) {
	merged := append([]ExSymbolRecoveryRow(nil), existing...)
	byKey := make(map[string]ExSymbolRecoveryRow, len(existing))
	bySID := make(map[int32]ExSymbolRecoveryRow, len(existing))
	for _, row := range existing {
		byKey[orm.InstrumentKey(row.Scope, row.Symbol)] = row
		bySID[row.ID] = row
	}
	overlap := false
	for _, row := range requested {
		key := orm.InstrumentKey(row.Scope, row.Symbol)
		if current, ok := byKey[key]; ok {
			overlap = true
			if !sameExSymbolRecoveryRow(current, row) {
				return nil, true, fmt.Errorf("logical symbol %s has conflicting metadata", key)
			}
			continue
		}
		if current, ok := bySID[row.ID]; ok {
			overlap = true
			return nil, true, fmt.Errorf("sid %d is already assigned to logical symbol %s", row.ID, orm.InstrumentKey(current.Scope, current.Symbol))
		}
		merged = append(merged, row)
		byKey[key] = row
		bySID[row.ID] = row
	}
	return merged, overlap, nil
}

func reconcilePendingExSymbolMarkers(ctx context.Context, q *storage.Queries, state *Catalog, root string) error {
	if state == nil {
		return fmt.Errorf("reconcile exsymbol recovery markers: symbol state is nil")
	}
	allocator := state.SidAllocator()
	unlockEnsure := allocator.LockEnsure()
	defer unlockEnsure()
	return reconcilePendingExSymbolMarkersLocked(ctx, q, state, root)
}

func waitForExSymbolRecoveryRows(ctx context.Context, q *storage.Queries, rows []ExSymbolRecoveryRow) (bool, error) {
	if len(rows) == 0 {
		return true, nil
	}
	if q == nil || q.DB == nil {
		return false, fmt.Errorf("wait for exsymbol recovery rows: database handle is nil")
	}
	return q.WaitRead(ctx, func() (bool, error) {
		for _, expected := range rows {
			item, err := questInstrumentBySID(ctx, q, expected.ID)
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			if !expected.matches(item) {
				return false, fmt.Errorf("exsymbol recovery sid %d: metadata conflict", expected.ID)
			}
		}
		return true, nil
	})
}

func replayMissingExSymbolRows(ctx context.Context, q *storage.Queries, marker exSymbolRecoveryMarker, rows []ExSymbolRecoveryRow, versionRoot string) error {
	if len(rows) == 0 {
		return nil
	}
	if q == nil || q.DB == nil {
		return fmt.Errorf("replay exsymbol recovery rows: database handle is nil")
	}
	fallbackTS := marker.CreatedAt.UTC()
	if fallbackTS.IsZero() {
		fallbackTS = time.Now().UTC()
	}
	floor := fallbackTS.Add(time.Duration(len(marker.Rows)) * time.Microsecond)
	for _, row := range rows {
		if row.WriteTS.After(floor) {
			floor = row.WriteTS
		}
	}
	if _, err := q.ReserveMetadataVersionsAtRoot(ctx, versionRoot, storage.InstrumentTableQ, 1, floor); err != nil {
		return fmt.Errorf("reserve exsymbol recovery highwater: %w", err)
	}
	for i, row := range rows {
		writeTS := row.WriteTS
		if writeTS.IsZero() {
			// Old markers have no write timestamp. Keep their replay timestamp
			// stable across recovery passes so repeated replays remain dedupable.
			offset := i
			for markerIndex, markerRow := range marker.Rows {
				if sameExSymbolRecoveryRow(markerRow, row) {
					offset = markerIndex
					break
				}
			}
			writeTS = fallbackTS.Add(time.Duration(offset) * time.Microsecond)
		}
		if err := insertInstrumentQuest(ctx, q.DB, &row.Instrument, writeTS, false); err != nil {
			return fmt.Errorf("replay exsymbol recovery sid %d: %w", row.ID, err)
		}
	}
	return nil
}

func markPendingExSymbolRowInserted(rs storage.RecoverySync, path string, row ExSymbolRecoveryRow) error {
	if path == "" {
		return nil
	}
	marker, err := readPendingExSymbolMarker(path)
	if err != nil {
		return err
	}
	key := orm.InstrumentKey(row.Scope, row.Symbol)
	for i, current := range marker.Rows {
		if orm.InstrumentKey(current.Scope, current.Symbol) != key {
			continue
		}
		if !sameExSymbolRecoveryRow(current, row) {
			return fmt.Errorf("exsymbol recovery marker %s has conflicting metadata for %s", path, key)
		}
		if current.Inserted != nil && *current.Inserted {
			return nil
		}
		inserted := true
		current.Inserted = &inserted
		marker.Rows[i] = current
		_, err := persistExSymbolRecoveryMarkerWithTempPrefix(rs, filepath.Dir(path), path, marker,
			fmt.Sprintf("%s%d-", exSymbolRecoveryMarkerPrefix, os.Getpid()))
		return err
	}
	return fmt.Errorf("exsymbol recovery marker %s does not contain %s", path, key)
}

func exSymbolRecoveryRowNeedsReplay(row ExSymbolRecoveryRow) bool {
	return row.Inserted == nil || !*row.Inserted
}

func reconcilePendingExSymbolMarkersLocked(ctx context.Context, q *storage.Queries, state *Catalog, root string) error {
	markers, err := readPendingExSymbolMarkers(root)
	if err != nil {
		return err
	}
	allocator := state.SidAllocator()
	reservations, err := planMarkerReservations(state, allocator.Namespace(), markers)
	if err != nil {
		return err
	}
	// Reserve every marker identity before checking WAL visibility. An
	// unresolved row is still an in-flight SID assignment and must not be
	// allocated again by a retry or sibling runtime.
	if err := allocator.reservePendingSIDBatch(reservations); err != nil {
		return fmt.Errorf("reserve exsymbol recovery marker SIDs: %w", err)
	}
	if q == nil || q.DB == nil {
		return fmt.Errorf("reconcile exsymbol recovery markers: database handle is nil")
	}
	for _, pending := range markers {
		path, marker := pending.path, pending.marker
		scan, err := scanMarkerRows(ctx, q, path, marker)
		if err != nil {
			return err
		}
		if len(scan.unresolved) > 0 {
			if err := awaitMarkerRows(ctx, q, allocator, path, marker, &scan); err != nil {
				return err
			}
		}
		if err := cacheVisibleMarkerRows(state, allocator, path, scan.visible); err != nil {
			return err
		}
		if scan.confirmed {
			if err := retireMarker(q, allocator, path, marker); err != nil {
				return err
			}
		}
	}
	return nil
}

// planMarkerReservations validates a set of pending markers against the current namespace and catalog and
// returns the SID reservations they stand for. It reads no storage: a marker of another namespace, a logical
// symbol or sid that two markers share, or a row that conflicts with the catalog fails the whole set.
func planMarkerReservations(state *Catalog, namespace string, markers []pendingExSymbolMarker) ([]sidReservation, error) {
	for _, pending := range markers {
		if pending.marker.Namespace != "" && pending.marker.Namespace != namespace {
			return nil, fmt.Errorf("exsymbol recovery marker %s belongs to storage namespace %q, current namespace is %q", pending.path, pending.marker.Namespace, namespace)
		}
	}
	seenKeys := make(map[string]string)
	seenSIDs := make(map[int32]string)
	reservations := make([]sidReservation, 0)
	for _, pending := range markers {
		for _, expected := range pending.marker.Rows {
			key := orm.InstrumentKey(expected.Scope, expected.Symbol)
			if previous, ok := seenKeys[key]; ok {
				return nil, fmt.Errorf("reconcile exsymbol recovery marker %s: logical symbol %s is also present in %s", pending.path, key, previous)
			}
			if previous, ok := seenSIDs[expected.ID]; ok {
				return nil, fmt.Errorf("reconcile exsymbol recovery marker %s: sid %d is also present in %s", pending.path, expected.ID, previous)
			}
			seenKeys[key] = pending.path
			seenSIDs[expected.ID] = pending.path
			if err := state.validateReservedSymbol(expected.exSymbol()); err != nil {
				return nil, fmt.Errorf("reconcile exsymbol recovery marker %s: %w", pending.path, err)
			}
			reservations = append(reservations, sidReservation{
				key: key,
				id:  expected.ID,
			})
		}
	}
	return reservations, nil
}

// markerScan is what one pass over a marker's rows found in the instrument table.
type markerScan struct {
	confirmed  bool                  // every row is visible and matches
	visible    []*orm.Instrument     // rows already visible, matching the marker
	unresolved []ExSymbolRecoveryRow // rows not visible yet
	replayable []ExSymbolRecoveryRow // unresolved rows whose insert never happened
}

// scanMarkerRows reads every row of a marker by sid. A missing row is unresolved, never an error: WAL
// visibility is asynchronous, so a first empty read proves nothing.
func scanMarkerRows(ctx context.Context, q *storage.Queries, path string, marker exSymbolRecoveryMarker) (markerScan, error) {
	scan := markerScan{
		confirmed:  true,
		visible:    make([]*orm.Instrument, 0, len(marker.Rows)),
		unresolved: make([]ExSymbolRecoveryRow, 0, len(marker.Rows)),
		replayable: make([]ExSymbolRecoveryRow, 0, len(marker.Rows)),
	}
	for _, expected := range marker.Rows {
		item, err := questInstrumentBySID(ctx, q, expected.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			scan.confirmed = false
			scan.unresolved = append(scan.unresolved, expected)
			if exSymbolRecoveryRowNeedsReplay(expected) {
				scan.replayable = append(scan.replayable, expected)
			}
			continue
		}
		if err != nil {
			return scan, fmt.Errorf("reconcile exsymbol recovery marker %s sid %d: %w", path, expected.ID, err)
		}
		if !expected.matches(item) {
			return scan, fmt.Errorf("reconcile exsymbol recovery marker %s sid %d: metadata conflict", path, expected.ID)
		}
		scan.visible = append(scan.visible, item)
	}
	return scan, nil
}

// awaitMarkerRows waits for the unresolved rows of a marker to become visible, replaying the ones that were
// never inserted when the wait times out. Rows that turn visible join scan.visible, and the marker counts as
// confirmed only when all of them are. A timeout is not an error: the marker stays for a later pass.
func awaitMarkerRows(ctx context.Context, q *storage.Queries, allocator *SIDAllocator, path string, marker exSymbolRecoveryMarker, scan *markerScan) error {
	ready, err := waitForExSymbolRecoveryRows(ctx, q, scan.unresolved)
	if err != nil {
		return fmt.Errorf("reconcile exsymbol recovery marker %s: wait for missing rows: %w", path, err)
	}
	if !ready && len(scan.replayable) > 0 {
		if err := replayMissingExSymbolRows(ctx, q, marker, scan.replayable, compactProcessLockRootForAllocator(allocator)); err != nil {
			return err
		}
		ready, err = waitForExSymbolRecoveryRows(ctx, q, scan.unresolved)
		if err != nil {
			return fmt.Errorf("reconcile exsymbol recovery marker %s: wait after replay: %w", path, err)
		}
	}
	if !ready {
		return nil
	}
	missingVisible := true
	for _, expected := range scan.unresolved {
		item, err := questInstrumentBySID(ctx, q, expected.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			missingVisible = false
			continue
		}
		if err != nil {
			return fmt.Errorf("reconcile exsymbol recovery marker %s sid %d: %w", path, expected.ID, err)
		}
		if !expected.matches(item) {
			return fmt.Errorf("reconcile exsymbol recovery marker %s sid %d: metadata conflict", path, expected.ID)
		}
		scan.visible = append(scan.visible, item)
	}
	if missingVisible {
		scan.confirmed = true
	}
	return nil
}

// cacheVisibleMarkerRows publishes the rows a marker confirmed to the catalog and marks their SIDs confirmed.
func cacheVisibleMarkerRows(state *Catalog, allocator *SIDAllocator, path string, visible []*orm.Instrument) error {
	for _, item := range visible {
		if err := state.validateReservedSymbol(item); err != nil {
			return fmt.Errorf("reconcile exsymbol recovery marker %s sid %d: %w", path, item.ID, err)
		}
		if err := allocator.markSIDConfirmed(orm.InstrumentKey(item.Scope, item.Symbol), item.ID); err != nil {
			return fmt.Errorf("reconcile exsymbol recovery marker %s sid %d: %w", path, item.ID, err)
		}
		if err := state.cacheExSymbolChecked(item); err != nil {
			return fmt.Errorf("reconcile exsymbol recovery marker %s sid %d: %w", path, item.ID, err)
		}
	}
	return nil
}

// retireMarker removes a fully confirmed marker and its shared reservations.
func retireMarker(q *storage.Queries, allocator *SIDAllocator, path string, marker exSymbolRecoveryMarker) error {
	if err := removePendingExSymbolMarker(q.RecoverySync(), path); err != nil {
		return err
	}
	if err := removeSharedSIDReservations(q.RecoverySync(), allocator, marker.Rows); err != nil {
		return fmt.Errorf("remove shared exsymbol recovery rows: %w", err)
	}
	return nil
}

func validExSymbolRecoveryMarker(marker exSymbolRecoveryMarker) bool {
	if marker.Version != exSymbolRecoveryVersion || marker.CreatedAt.IsZero() || len(marker.Rows) == 0 {
		return false
	}
	byKey := make(map[string]ExSymbolRecoveryRow, len(marker.Rows))
	bySID := make(map[int32]string, len(marker.Rows))
	for _, row := range marker.Rows {
		if row.ID <= 0 || row.Scope == "" || row.Symbol == "" {
			return false
		}
		key := orm.InstrumentKey(row.Scope, row.Symbol)
		if _, ok := byKey[key]; ok {
			return false
		}
		if _, ok := bySID[row.ID]; ok {
			return false
		}
		byKey[key] = row
		bySID[row.ID] = key
	}
	return true
}

func (r ExSymbolRecoveryRow) exSymbol() *orm.Instrument {
	item := r.Instrument.Clone()
	if !r.WriteTS.IsZero() {
		item.Ver = r.WriteTS.UnixMicro()
	}
	return item
}

func sameExSymbolRecoveryRow(a, b ExSymbolRecoveryRow) bool {
	return orm.SameInstrument(&a.Instrument, &b.Instrument)
}

func sameExSymbolRecoveryRows(a, b []ExSymbolRecoveryRow) bool {
	if len(a) != len(b) {
		return false
	}
	byKey := make(map[string]ExSymbolRecoveryRow, len(a))
	for _, row := range a {
		byKey[orm.InstrumentKey(row.Scope, row.Symbol)] = row
	}
	if len(byKey) != len(a) {
		return false
	}
	for _, row := range b {
		previous, ok := byKey[orm.InstrumentKey(row.Scope, row.Symbol)]
		if !ok || !sameExSymbolRecoveryRow(previous, row) {
			return false
		}
	}
	return true
}

func (r ExSymbolRecoveryRow) matches(item *orm.Instrument) bool {
	return item != nil && orm.SameInstrument(&r.Instrument, item)
}

func removePendingExSymbolMarker(rs storage.RecoverySync, path string) error {
	if path == "" {
		return nil
	}
	payload, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read exsymbol recovery marker %s before removal: %w", path, err)
	}
	if err := syncExistingExSymbolRecoveryFile(rs, path); err != nil {
		return fmt.Errorf("sync exsymbol recovery marker %s before removal: %w", path, err)
	}
	if err := os.Remove(path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("remove exsymbol recovery marker %s: %w", path, err)
	}
	if err := rs.Dir(filepath.Dir(path)); err != nil {
		if restoreErr := restoreExSymbolRecoveryMarker(rs, path, payload); restoreErr != nil {
			return fmt.Errorf("sync removed exsymbol recovery marker directory %s: %w (restore marker: %v)", filepath.Dir(path), err, restoreErr)
		}
		return fmt.Errorf("sync removed exsymbol recovery marker directory %s: %w", filepath.Dir(path), err)
	}
	return nil
}

// removePendingExSymbolMarkerRows removes only rows that have been verified.
// A marker may contain other unresolved rows after overlapping retries were
// merged; deleting the whole file would discard their recovery information.
func removePendingExSymbolMarkerRows(rs storage.RecoverySync, path string, rows []ExSymbolRecoveryRow) error {
	if path == "" || len(rows) == 0 {
		return nil
	}
	marker, err := readPendingExSymbolMarker(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	requested := make(map[string]ExSymbolRecoveryRow, len(rows))
	for _, row := range rows {
		requested[orm.InstrumentKey(row.Scope, row.Symbol)] = row
	}
	remaining := make([]ExSymbolRecoveryRow, 0, len(marker.Rows))
	removed := 0
	for _, current := range marker.Rows {
		key := orm.InstrumentKey(current.Scope, current.Symbol)
		want, ok := requested[key]
		if !ok {
			remaining = append(remaining, current)
			continue
		}
		if !sameExSymbolRecoveryRow(current, want) {
			return fmt.Errorf("exsymbol recovery marker %s has conflicting metadata for %s", path, key)
		}
		removed++
	}
	if removed == 0 {
		return fmt.Errorf("exsymbol recovery marker %s does not contain requested rows", path)
	}
	if len(remaining) == 0 {
		return removePendingExSymbolMarker(rs, path)
	}
	marker.Rows = remaining
	marker.CreatedAt = time.Now().UTC()
	_, err = persistExSymbolRecoveryMarkerWithTempPrefix(rs, filepath.Dir(path), path, marker,
		fmt.Sprintf("%s%d-", exSymbolRecoveryMarkerPrefix, os.Getpid()))
	return err
}

func syncExistingExSymbolRecoveryFile(rs storage.RecoverySync, path string) error {
	// FlushFileBuffers requires a writable handle on Windows. Opening without
	// truncation also keeps Unix's existing file durability boundary.
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	syncErr := rs.File(file)
	closeErr := file.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func restoreExSymbolRecoveryMarker(rs storage.RecoverySync, path string, payload []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if os.IsExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("recreate exsymbol recovery marker: %w", err)
	}
	if err := storage.WriteAndSyncExSymbolRecoveryFile(rs, file, payload); err != nil {
		_ = file.Close()
		return fmt.Errorf("rewrite exsymbol recovery marker: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close restored exsymbol recovery marker: %w", err)
	}
	if err := rs.Dir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("sync restored exsymbol recovery marker directory: %w", err)
	}
	return nil
}
