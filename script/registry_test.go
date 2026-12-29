package script

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

func src(ver int, body string) string {
	return fmt.Sprintf("const meta={name:'reg',slot:'research',version:%d}; function run(ctx){ %s }", ver, body)
}

func newReg(t *testing.T, opts ...RegistryOptions) (*Registry, Store) {
	s := NewFileStore(t.TempDir())
	return NewRegistry(s, opts...), s
}

func TestRegistryActivateRollbackDisable(t *testing.T) {
	r, s := newReg(t)
	for i := 1; i <= 3; i++ {
		if _, _, err := s.Put("reg", src(i, fmt.Sprintf("return {notes:'v%d'};", i)), "", ""); err != nil {
			t.Fatal(err)
		}
	}
	type ev struct {
		name     string
		old, new *Program
	}
	var evs []ev
	r.Subscribe(func(n string, o, nw *Program) { evs = append(evs, ev{n, o, nw}) })
	if r.Get("reg") != nil {
		t.Fatal("nothing active yet")
	}
	p3, err := r.Activate("reg", 0)
	if err != nil || p3.Meta.Version != 3 || r.Get("reg") != p3 || r.Version("reg") != 3 {
		t.Fatalf("%v", err)
	}
	if _, err := r.Activate("reg", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Activate("reg", 2); err != nil {
		t.Fatal(err)
	}
	p, err := r.Rollback("reg")
	if err != nil || p.Meta.Version != 1 || r.Version("reg") != 1 {
		t.Fatalf("%v", err)
	}
	if _, err := r.Rollback("reg"); !errors.Is(err, ErrNoPrevious) {
		t.Fatal(err)
	}
	if n, _, _ := s.Active("reg"); n != 1 {
		t.Fatal("store active must follow")
	}
	if err := r.Disable("reg"); err != nil || r.Get("reg") != nil {
		t.Fatal(err)
	}
	if n, _, _ := s.Active("reg"); n != 0 {
		t.Fatal("disabled in store")
	}
	if len(evs) != 5 || evs[0].old != nil || evs[0].new == nil || evs[4].new != nil || evs[4].old == nil {
		t.Fatalf("events %d", len(evs))
	}
	// bad compile leaves live version untouched
	_, _, _ = s.Put("reg", "function (", "", "")
	_, _ = r.Activate("reg", 1)
	if _, err := r.Activate("reg", 4); err == nil || r.Version("reg") != 1 {
		t.Fatalf("broken version must not replace live: %v", err)
	}
	// Load from a fresh registry follows the store
	r2 := NewRegistry(s)
	if err := r2.LoadAll(); err != nil || r2.Version("reg") != 1 {
		t.Fatal(err)
	}
}

func TestRegistryAutoRollback(t *testing.T) {
	var from, to atomic.Int32
	r, s := newReg(t, RegistryOptions{MaxFailures: 3, OnAutoRollback: func(n string, f, t2 int) { from.Store(int32(f)); to.Store(int32(t2)) }})
	_, _, _ = s.Put("reg", src(1, "return {};"), "", "")
	_, _, _ = s.Put("reg", src(2, "throw new Error('x');"), "", "")
	_, _, _ = s.Put("reg", src(3, "throw new Error('y');"), "", "")
	for _, version := range []int{1, 2, 3} {
		if _, err := r.Activate("reg", version); err != nil {
			t.Fatal(err)
		}
	}
	var notified []*Program
	r.Subscribe(func(n string, o, nw *Program) { notified = append(notified, nw) })
	r.ReportFailure("reg")
	r.ReportFailure("reg")
	r.ReportSuccess("reg") // resets the streak
	r.ReportFailure("reg")
	r.ReportFailure("reg")
	if r.Version("reg") != 3 {
		t.Fatal("rolled back too early")
	}
	if !r.ReportFailure("reg") || r.Version("reg") != 2 {
		t.Fatalf("expected rollback to 2, at %d", r.Version("reg"))
	}
	if from.Load() != 3 || to.Load() != 2 || len(notified) != 1 || notified[0].Meta.Version != 2 {
		t.Fatal("callbacks")
	}
	// v3 is marked bad; failing v2 goes to v1, never back to v3
	for i := 0; i < 3; i++ {
		r.ReportFailure("reg")
	}
	if r.Version("reg") != 1 {
		t.Fatalf("at %d", r.Version("reg"))
	}
	// v1 fails with nothing earlier: disabled
	for i := 0; i < 3; i++ {
		r.ReportFailure("reg")
	}
	if r.Get("reg") != nil || to.Load() != 0 {
		t.Fatal("must disable when no healthy version remains")
	}
	if n, _, _ := s.Active("reg"); n != 0 {
		t.Fatal("store must reflect disable")
	}
}

func TestRegistryStaleFailureIgnored(t *testing.T) {
	r, s := newReg(t, RegistryOptions{MaxFailures: 1})
	_, _, _ = s.Put("reg", src(1, "return {};"), "", "")
	_, _, _ = s.Put("reg", src(2, "return {};"), "", "")
	old, _ := r.Activate("reg", 1)
	_, _ = r.Activate("reg", 2)
	if r.ReportFailureFor("reg", old) || r.Version("reg") != 2 {
		t.Fatal("late failure of a replaced program must be ignored")
	}
}

func TestRegistryConcurrentHotSwap(t *testing.T) {
	r, s := newReg(t)
	for i := 1; i <= 3; i++ {
		_, _, _ = s.Put("reg", src(i, fmt.Sprintf("return {notes:'v%d'};", i)), "", "")
	}
	if _, err := r.Activate("reg", 1); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				p := r.Get("reg")
				if p == nil {
					t.Error("program vanished during swap")
					return
				}
				res, err := p.Call(context.Background(), CallInput{}, true)
				if err != nil {
					t.Error(err)
					return
				}
				want := fmt.Sprintf("v%d", p.Meta.Version)
				if res.Output.(map[string]any)["notes"].([]any)[0] != want {
					t.Errorf("call mixed versions: %v vs %s", res.Output, want)
					return
				}
				r.ReportSuccess("reg")
			}
		}()
	}
	for i := 0; i < 60; i++ {
		if _, err := r.Activate("reg", i%3+1); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
}

// A version that was stored but never activated is no rollback target, however it ranks.
func TestRegistryRollsBackOnlyToActivatedVersions(t *testing.T) {
	r, s := newReg(t, RegistryOptions{MaxFailures: 1})
	for n := 1; n <= 4; n++ {
		_, _, _ = s.Put("reg", src(n, "return {};"), "", "")
	}
	for _, version := range []int{3, 1, 4} {
		if _, err := r.Activate("reg", version); err != nil {
			t.Fatal(err)
		}
	}
	// the automatic rollback takes the version activated most recently, a requested one the nearest lower
	if !r.ReportFailure("reg") || r.Version("reg") != 1 {
		t.Fatalf("automatic rollback to %d", r.Version("reg"))
	}
	if _, err := r.Rollback("reg"); !errors.Is(err, ErrNoPrevious) {
		t.Fatalf("v2 was never active: %v", err)
	}
	if !r.ReportFailure("reg") || r.Version("reg") != 3 {
		t.Fatalf("automatic rollback to %d", r.Version("reg"))
	}
	if !r.ReportFailure("reg") || r.Get("reg") != nil {
		t.Fatalf("v2 must not go live: %d", r.Version("reg"))
	}
}

// An index written before activations were recorded knows only the active version.
func TestStoreActivationsOfAnOldIndex(t *testing.T) {
	dir := t.TempDir()
	s := NewFileStore(dir)
	_, _, _ = s.Put("reg", src(1, "return {};"), "", "")
	_, _, _ = s.Put("reg", src(2, "return {};"), "", "")
	if err := s.SetActive("reg", 2); err != nil {
		t.Fatal(err)
	}
	index := filepath.Join(dir, "reg", "index.json")
	raw, err := os.ReadFile(index)
	if err != nil {
		t.Fatal(err)
	}
	var old map[string]any
	if err := json.Unmarshal(raw, &old); err != nil {
		t.Fatal(err)
	}
	delete(old, "activated")
	raw, _ = json.Marshal(old)
	if err := os.WriteFile(index, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Activated("reg"); err != nil || !slices.Equal(got, []int{2}) {
		t.Fatalf("%v %v", got, err)
	}
	if err := s.SetActive("reg", 1); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Activated("reg"); !slices.Equal(got, []int{2, 1}) {
		t.Fatalf("%v", got)
	}
}
