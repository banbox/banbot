//go:build !aix && !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd && !solaris && !windows

package qdbx

import (
	"fmt"
	"os"
)

func tryOSLock(_ *os.File, _ bool) (bool, error) {
	return false, fmt.Errorf("cross-process compact locks are unsupported on this platform")
}

func unlockOSLock(_ *os.File) error {
	return nil
}
