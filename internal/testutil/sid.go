package testutil

import "math/rand/v2"

// UniqueSID returns a random instrument id in [base, base+1_000_000) for tests that write rows to a shared
// real database. A clock-derived id is not unique enough: macOS clocks tick in microseconds, so
// UnixNano()%1_000_000 yields only 1000 distinct values, and any row a crashed run left behind then collides.
// Tests must still delete their rows when they finish.
func UniqueSID(base int32) int32 {
	return base + rand.Int32N(1_000_000)
}
