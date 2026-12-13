//go:build windows

package testenv

// LockRealDB is a no-op on Windows: the integration databases are only used from Unix development machines.
func LockRealDB() (unlock func()) { return func() {} }
