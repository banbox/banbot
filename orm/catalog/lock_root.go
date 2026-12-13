package catalog

// compactProcessLockRootForAllocator is the lease directory of the SID allocator: the shared coordination root
// of its storage namespace.
func compactProcessLockRootForAllocator(allocator *SIDAllocator) string {
	return allocator.SharedReservationRoot()
}
