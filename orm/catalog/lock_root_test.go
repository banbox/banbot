package catalog

import (
	"testing"
)

func TestSymbolStateStorageIdentityUsesAllocatorNamespace(t *testing.T) {
	state := NewCatalogWithAllocator(NewSIDAllocatorForNamespace("explicit:catalog-a"))
	if got := state.StorageIdentity(); got != "explicit:catalog-a" {
		t.Fatalf("symbol state storage identity = %q, want %q", got, "explicit:catalog-a")
	}
	var nilState *Catalog
	if got := nilState.StorageIdentity(); got != "" {
		t.Fatalf("nil symbol state storage identity = %q, want empty", got)
	}
}

func TestCompactProcessLockRootForAllocatorUsesExplicitIdentity(t *testing.T) {
	explicit := NewSIDAllocatorForStorage("explicit:runtime-lock", t.TempDir())
	if got := compactProcessLockRootForAllocator(explicit); got != explicit.SharedReservationRoot() {
		t.Fatalf("explicit allocator lock root = %q, want %q", got, explicit.SharedReservationRoot())
	}
}
