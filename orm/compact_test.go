package orm

import (
	"context"
	"crypto/sha256"
	"reflect"
	"testing"

	"github.com/banbox/banbot/orm/qdbx"
)

func TestCompactProcessLockSerializesWorkers(t *testing.T) {
	root := t.TempDir()
	releaseFirst, acquired, err := qdbx.TryLock(root, "sranges_q", qdbx.LockExclusive)
	if err != nil || !acquired {
		t.Fatalf("acquire first compact process lock: acquired=%v err=%v", acquired, err)
	}
	_, acquired, err = qdbx.TryLock(root, "sranges_q", qdbx.LockExclusive)
	if err != nil {
		t.Fatalf("acquire competing compact process lock: %v", err)
	}
	if acquired {
		t.Fatal("second worker acquired the same table process lock")
	}
	if err := releaseFirst(); err != nil {
		t.Fatalf("release first compact process lock: %v", err)
	}
	releaseNext, acquired, err := qdbx.TryLock(root, "sranges_q", qdbx.LockExclusive)
	if err != nil || !acquired {
		t.Fatalf("reacquire compact process lock: acquired=%v err=%v", acquired, err)
	}
	if err := releaseNext(); err != nil {
		t.Fatalf("release reacquired compact process lock: %v", err)
	}
}

func TestCompactProcessLockAllowsConcurrentSharedLeases(t *testing.T) {
	root := t.TempDir()
	releaseFirst, err := qdbx.Lock(context.Background(), root, "sranges_q", qdbx.LockShared)
	if err != nil {
		t.Fatalf("acquire first shared lease: %v", err)
	}
	defer releaseFirst()
	releaseSecond, err := qdbx.Lock(context.Background(), root, "sranges_q", qdbx.LockShared)
	if err != nil {
		t.Fatalf("acquire second shared lease: %v", err)
	}
	if err := releaseSecond(); err != nil {
		t.Fatalf("release second shared lease: %v", err)
	}
}

func TestCompactProcessSharedLeaseBlocksExclusiveLease(t *testing.T) {
	root := t.TempDir()
	releaseShared, err := qdbx.Lock(context.Background(), root, "sranges_q", qdbx.LockShared)
	if err != nil {
		t.Fatalf("acquire shared lease: %v", err)
	}
	_, acquired, err := qdbx.TryLock(root, "sranges_q", qdbx.LockExclusive)
	if err != nil {
		t.Fatalf("try exclusive lease: %v", err)
	}
	if acquired {
		t.Fatal("exclusive compact lease acquired while an ordinary access lease was held")
	}
	if err := releaseShared(); err != nil {
		t.Fatalf("release shared lease: %v", err)
	}
}

func TestFileQuestRewriteIntentStoreRoundTrip(t *testing.T) {
	store := &qdbx.FileIntentStore{Root: t.TempDir()}
	intent := &qdbx.Intent{
		Version: 1, Kind: "compact", Source: "source", Temp: "source_compact_1", Backup: "source_backup_1",
		CompactMeta:     &qdbx.CompactSpec{LatestByKeys: "sid", PartitionBy: "DAY"},
		CompactSnapshot: &qdbx.CompactSnapshot{RowCount: 3, Fingerprint: sha256.Sum256([]byte("snapshot"))},
	}
	if err := store.Save(intent); err != nil {
		t.Fatal(err)
	}
	loaded, err := store.Load("source")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(loaded, intent) {
		t.Fatalf("loaded intent = %+v, want %+v", loaded, intent)
	}
	if err := store.Remove("source"); err != nil {
		t.Fatal(err)
	}
	loaded, err = store.Load("source")
	if err != nil || loaded != nil {
		t.Fatalf("removed intent still visible: intent=%+v err=%v", loaded, err)
	}
}
