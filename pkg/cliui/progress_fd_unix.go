//go:build unix

package cliui

import (
	"fmt"
	"os"
	"syscall"
)

// DupProgressFD returns a private duplicate of an inherited descriptor. The caller owns the duplicate; the
// original keeps its owner (the parent's pipe, a test's file). Never wrap the inherited number itself with
// os.NewFile: that file's finalizer closes the number once it is unreachable, and the number may by then belong
// to an unrelated open file (a lock file, a socket).
func DupProgressFD(fd int) (*os.File, error) {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	dup, err := syscall.Dup(fd)
	if err != nil {
		return nil, fmt.Errorf("descriptor %d is not open: %w", fd, err)
	}
	syscall.CloseOnExec(dup)
	return os.NewFile(uintptr(dup), "progress"), nil
}
