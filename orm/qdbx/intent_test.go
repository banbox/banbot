package qdbx

import (
	"errors"
	"testing"
)

func TestMemIntentStoreRoundTrip(t *testing.T) {
	store := NewMemIntentStore()
	if got, err := store.Load("source"); got != nil || err != nil {
		t.Fatalf("empty store Load = (%v, %v)", got, err)
	}
	if store.Pending("source") {
		t.Fatal("empty store reports a pending intent")
	}

	intent := &Intent{
		Version: intentVersion, Kind: "table", Source: "source", Temp: "tmp", Backup: "backup",
		SIDColumn: "sid", SourcePredicate: "sid = 7",
		TableSnapshot: &TableSnapshot{Columns: swapColumns, Counts: map[int32]int64{7: 1}, RowCount: 1},
	}
	mustNoErr(t, store.Save(intent))
	if !store.Pending("source") || store.Pending("other") {
		t.Fatal("Pending does not follow the saved source")
	}
	got, err := store.Load("source")
	mustNoErr(t, err)
	if got == nil || got == intent || got.Temp != "tmp" || got.Backup != "backup" || got.SourcePredicate != "sid = 7" || got.TableSnapshot.RowCount != 1 {
		t.Fatalf("Load = %+v, want a copy of the saved intent", got)
	}
	// The stored value is a copy: editing the loaded intent does not change the store.
	got.Temp = "changed"
	if again, _ := store.Load("source"); again.Temp != "tmp" {
		t.Fatalf("store aliased the loaded intent: %+v", again)
	}

	mustNoErr(t, store.Remove("source"))
	if got, err := store.Load("source"); got != nil || err != nil {
		t.Fatalf("Load after Remove = (%v, %v)", got, err)
	}
	mustNoErr(t, store.Remove("source")) // removing a missing intent is not an error
}

func TestMemIntentStoreErrorHooks(t *testing.T) {
	store := NewMemIntentStore()
	failure := errors.New("store failure")
	store.SaveErr = failure
	if err := store.Save(&Intent{Source: "source"}); !errors.Is(err, failure) {
		t.Fatalf("Save = %v", err)
	}
	if store.Pending("source") {
		t.Fatal("failed Save stored the intent")
	}
	store.SaveErr = nil
	mustNoErr(t, store.Save(&Intent{Source: "source"}))
	store.LoadErr, store.RemoveErr = failure, failure
	if _, err := store.Load("source"); !errors.Is(err, failure) {
		t.Fatalf("Load = %v", err)
	}
	if err := store.Remove("source"); !errors.Is(err, failure) || !store.Pending("source") {
		t.Fatalf("Remove = %v pending=%v", err, store.Pending("source"))
	}
}

func TestZeroMemIntentStoreSaves(t *testing.T) {
	var store MemIntentStore
	mustNoErr(t, store.Save(&Intent{Source: "source"}))
	if !store.Pending("source") {
		t.Fatal("zero-value store dropped the intent")
	}
}
