package entry

import (
	"os"
	"time"

	"github.com/banbox/banbot/execution/store"
	"path/filepath"
	"runtime"
	"testing"
)

// The progress sink must never own the inherited descriptor number: a *os.File made from the bare number closes it
// when collected, and by then the number may belong to an unrelated file (an execution lease lock, whose flock a
// stray close drops, letting a second writer in). The sink writes through a duplicate: closing or collecting it
// leaves the original descriptor untouched.
func TestProgressWriterDoesNotOwnInheritedDescriptor(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "progress"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := progressWriter(int(f.Fd()))
	file, ok := w.(*os.File)
	if !ok || file == f {
		t.Fatalf("progress writer is not a private file: %T", w)
	}
	if file.Fd() == f.Fd() {
		t.Fatal("progress writer shares the inherited descriptor number")
	}
	if _, err := w.Write([]byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	if _, err := f.Write([]byte("b")); err != nil {
		t.Fatal("closing the sink closed the owner's descriptor:", err)
	}
	if got, _ := os.ReadFile(f.Name()); string(got) != "ab" {
		t.Fatalf("progress bytes = %q", got)
	}
	if progressWriter(1<<20) != os.Stdout {
		t.Fatal("closed descriptor must fall back to stdout")
	}
}

// The failure this guards (seen as "shared sender bypassed actual entry lease"): the owner closes its progress file,
// the number is reused by a lease lock file, and the sink's stale file is then collected, closing the number and
// with it the flock, so a second holder of the same physical account is admitted.
func TestProgressWriterCollectionKeepsLeaseFence(t *testing.T) {
	dir := t.TempDir()
	prg, err := os.Create(filepath.Join(dir, "progress"))
	if err != nil {
		t.Fatal(err)
	}
	w := progressWriter(int(prg.Fd()))
	_, _ = w.Write([]byte("x"))
	w = nil
	if err := prg.Close(); err != nil {
		t.Fatal(err)
	}
	release, err := store.AcquireStoreLease("fence", dir) // takes the lowest free number: the progress file's
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	collected := make(chan struct{})
	func() { barrier := new(int); runtime.SetFinalizer(barrier, func(*int) { close(collected) }) }()
	runtime.GC()
	runtime.GC()
	select {
	case <-collected: // finalizers run in order of collection: the sink's file ran before or with the barrier
	case <-time.After(time.Second):
	}
	if second, err := store.AcquireStoreLease("fence", dir); err == nil {
		second()
		t.Fatal("collecting the progress sink dropped the held lease")
	}
}
