package store

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// SnapshotHashID is the dedup key of an SDK cumulative order report: an unframed hash of its parts. Internal IDs use
// ledger.RebalanceID, which frames each typed component.
func SnapshotHashID(parts ...any) string {
	hash := sha256.Sum256([]byte(fmt.Sprint(parts...)))
	return hex.EncodeToString(hash[:16])
}
