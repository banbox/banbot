//go:build !windows && !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package hub

import "os"

// No portable file lock: the registry is only updated by one process at a time on such platforms.
func lockHubRecoveryFile(*os.File) error   { return nil }
func unlockHubRecoveryFile(*os.File) error { return nil }
