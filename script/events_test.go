package script

import (
	"os"
	"path/filepath"
	"testing"
)

func TestStoreActivatedMS(t *testing.T) {
	dir := t.TempDir()
	s := NewFileStore(dir)
	_, _, _ = s.Put("abc", "const a=1;", "", "bob")
	_, _, _ = s.Put("abc", "const a=2;", "", "")
	if _, vi, _ := s.Active("abc"); vi.ActivatedMS != 0 {
		t.Fatalf("not active yet: %+v", vi)
	}
	if err := s.SetActive("abc", 2); err != nil {
		t.Fatal(err)
	}
	ver, vi, _ := s.Active("abc")
	if ver != 2 || vi.ActivatedMS == 0 {
		t.Fatalf("%d %+v", ver, vi)
	}
	// persisted across store instances; History reports it on the active version only
	h, _ := NewFileStore(dir).History("abc")
	if h[0].ActivatedMS != 0 || h[1].ActivatedMS != vi.ActivatedMS || h[0].Author != "bob" {
		t.Fatalf("%+v", h)
	}
	_ = s.SetActive("abc", 0)
	if _, vi, _ := s.Active("abc"); vi.ActivatedMS != 0 {
		t.Fatal("disable clears activation time")
	}
	// legacy index without activatedMS still loads
	legacy := `{"versions":[{"n":1,"hash":"h","createdMS":1}],"active":1}`
	_ = os.MkdirAll(filepath.Join(dir, "old"), 0o755)
	_ = os.WriteFile(filepath.Join(dir, "old", "index.json"), []byte(legacy), 0o644)
	if ver, vi, err := NewFileStore(dir).Active("old"); err != nil || ver != 1 || vi.ActivatedMS != 0 {
		t.Fatalf("%d %+v %v", ver, vi, err)
	}
}

func TestAutoRollbackEventsPersistAndCap(t *testing.T) {
	dir := t.TempDir()
	s := NewFileStore(dir)
	es := s.(EventStore)
	if evs, err := es.AutoRollbacks("abc"); err != nil || len(evs) != 0 {
		t.Fatal(evs, err)
	}
	_, _, _ = s.Put("abc", "const a=1;", "", "")
	for i := 1; i <= 60; i++ {
		if err := es.AppendAutoRollback("abc", AutoRollbackEvent{AtMS: int64(i), From: i, To: i - 1}); err != nil {
			t.Fatal(err)
		}
	}
	evs, _ := NewFileStore(dir).(EventStore).AutoRollbacks("abc")
	if len(evs) != 50 || evs[0].From != 11 || evs[49].From != 60 {
		t.Fatalf("%d %+v", len(evs), evs[0])
	}
	if err := es.AppendAutoRollback("missing", AutoRollbackEvent{}); err == nil {
		t.Fatal("unknown script must error")
	}
	if err := es.AppendAutoRollback("../x", AutoRollbackEvent{}); err == nil {
		t.Fatal("bad name must error")
	}
}

func TestRegistryRecordsAutoRollback(t *testing.T) {
	var called int
	s := NewFileStore(t.TempDir())
	r := NewRegistry(s, RegistryOptions{MaxFailures: 1, OnAutoRollback: RecordAutoRollbacks(s, func(string, int, int) { called++ })})
	_, _, _ = s.Put("reg", src(1, "return {};"), "", "")
	_, _, _ = s.Put("reg", src(2, "return {};"), "", "")
	for _, version := range []int{1, 2} {
		if _, err := r.Activate("reg", version); err != nil {
			t.Fatal(err)
		}
	}
	if !r.ReportFailure("reg") || called != 1 {
		t.Fatal("expected auto rollback")
	}
	evs, _ := s.(EventStore).AutoRollbacks("reg")
	if len(evs) != 1 || evs[0].From != 2 || evs[0].To != 1 || evs[0].AtMS == 0 {
		t.Fatalf("%+v", evs)
	}
}
