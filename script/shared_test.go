package script

import "testing"

func TestSharedSetKeepsOneStorePerDirAndNothingAcrossSets(t *testing.T) {
	dir := t.TempDir()
	a, b := NewSharedSet(), NewSharedSet()
	storeA, regA, err := a.Get(dir)
	if err != nil {
		t.Fatal(err)
	}
	storeA2, regA2, err := a.Get(dir + "/")
	if err != nil || storeA2 != storeA || regA2 != regA {
		t.Fatalf("one set must return the same store and registry for a directory: %v", err)
	}
	storeB, regB, err := b.Get(dir)
	if err != nil {
		t.Fatal(err)
	}
	if storeB == storeA || regB == regA {
		t.Fatal("independent sets must not share a store or registry")
	}
}
