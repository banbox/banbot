package store

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// Only persisted-v1 identity lookup and SDK cumulative duplicate IDs retain
// this encoding. New internal IDs frame each typed component independently.
func LegacyRebalanceID(parts ...any) string {
	hash := sha256.Sum256([]byte(fmt.Sprint(parts...)))
	return hex.EncodeToString(hash[:16])
}
