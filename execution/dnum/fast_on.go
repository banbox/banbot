//go:build !dnumslow

package dnum

// fast enables the allocation-free paths. Building with -tags dnumslow turns them off, so that every
// operation is computed by shopspring/decimal: running a test suite both ways proves that the fast paths
// change nothing.
const fast = true
