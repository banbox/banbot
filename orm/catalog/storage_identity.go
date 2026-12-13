package catalog

// StorageIdentity returns the namespace owned by this symbol state. Runtime
// composition stores its explicit namespace on the shared SID allocator; an
// unbound state returns an empty identity.
func (s *Catalog) StorageIdentity() string {
	if s == nil {
		return ""
	}
	s.mu.RLock()
	allocator := s.allocator
	s.mu.RUnlock()
	return allocator.Namespace()
}
