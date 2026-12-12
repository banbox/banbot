package orm

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
)

// CompactProcessLockRootForIdentity maps a storage identity to the directory of the cross-process leases of that
// storage (QuestDB table leases, rewrite intents, metadata version markers). Storages with the same identity
// share it; independent databases do not.
func CompactProcessLockRootForIdentity(identity string) string {
	identity = strings.TrimSpace(identity)
	if identity == "" {
		return ""
	}
	digest := sha256.Sum256([]byte(identity))
	return filepath.Join(os.TempDir(), "banbot", "compact", hex.EncodeToString(digest[:]))
}

// compactProcessLockRootForAllocator is the lease directory of the SID allocator: the shared coordination root
// of its storage namespace.
func compactProcessLockRootForAllocator(allocator *SIDAllocator) string {
	return allocator.sharedReservationRoot()
}
