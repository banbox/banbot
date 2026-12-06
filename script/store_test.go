package script

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestStoreAppendOnlyIdempotent(t *testing.T) {
	dir := t.TempDir()
	s := NewFileStore(dir)
	v1, h1, err := s.Put("abc", "const a=1;\n", "first", "me")
	if err != nil || v1 != 1 {
		t.Fatal(v1, err)
	}
	v, h, _ := s.Put("abc", "const a=1;\r\n", "again", "me") // same normalized hash, latest
	if v != 1 || h != h1 {
		t.Fatalf("idempotent: %d", v)
	}
	v2, h2, _ := s.Put("abc", "const a=2;", "second", "me")
	if v2 != 2 || h2 == h1 {
		t.Fatal(v2)
	}
	v3, _, _ := s.Put("abc", "const a=1;", "back to 1", "me") // not latest -> new version
	if v3 != 3 {
		t.Fatalf("v3=%d", v3)
	}
	src, vi, err := s.Get("abc", 1)
	if err != nil || src != "const a=1;\n" || vi.Note != "first" || vi.Author != "me" || vi.CreatedMS == 0 {
		t.Fatalf("%q %+v %v", src, vi, err)
	}
	if src, _, _ = s.Get("abc", 0); src != "const a=1;" {
		t.Fatalf("latest %q", src)
	}
	if _, err := os.Stat(filepath.Join(dir, "abc", "0003.js")); err != nil {
		t.Fatal(err)
	}
	if err := s.SetActive("abc", 2); err != nil {
		t.Fatal(err)
	}
	if n, _, _ := NewFileStore(dir).Active("abc"); n != 2 { // persisted
		t.Fatal("active not persisted")
	}
	if err := s.SetActive("abc", 9); err == nil {
		t.Fatal("unknown version")
	}
	hist, _ := s.History("abc")
	if len(hist) != 3 {
		t.Fatal(len(hist))
	}
	if l, _ := s.List(); len(l) != 1 || l[0] != "abc" {
		t.Fatal(l)
	}
	if _, _, err := s.Get("nope", 1); err != ErrNotFound {
		t.Fatal(err)
	}
}

func TestStorePathTraversal(t *testing.T) {
	dir := t.TempDir()
	s := NewFileStore(filepath.Join(dir, "store"))
	for _, n := range []string{"../x", "a/b", "", "..", "A", ".hidden", "a b", string(make([]byte, 65))} {
		if _, _, err := s.Put(n, "x", "", ""); err == nil {
			t.Fatalf("%q must be rejected", n)
		}
		if _, _, err := s.Get(n, 1); err == nil {
			t.Fatalf("%q get must be rejected", n)
		}
		if err := s.SetActive(n, 1); err == nil {
			t.Fatal("setactive")
		}
	}
	if ents, _ := os.ReadDir(dir); len(ents) != 0 {
		t.Fatalf("nothing may be created outside the store: %v", ents)
	}
}

func TestStoreConcurrent(t *testing.T) {
	s := NewFileStore(t.TempDir())
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, _, err := s.Put("c", fmt.Sprintf("const i=%d;", i%10), "", ""); err != nil {
				t.Error(err)
			}
			_, _ = s.History("c")
		}(i)
	}
	wg.Wait()
	h, err := s.History("c")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for _, v := range h {
		if seen[v.N] {
			t.Fatalf("duplicate version %d", v.N)
		}
		seen[v.N] = true
		src, _, err := s.Get("c", v.N)
		if err != nil || sourceHash(src) != v.Hash {
			t.Fatalf("version %d corrupt: %v", v.N, err)
		}
	}
	for i := 1; i <= len(h); i++ {
		if !seen[i] {
			t.Fatalf("gap at %d", i)
		}
	}
}
