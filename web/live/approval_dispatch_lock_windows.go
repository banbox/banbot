package live

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

func lockApprovalDispatch(file *os.File) error {
	return windows.LockFileEx(windows.Handle(file.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, new(windows.Overlapped))
}

func dispatchLockBusy(err error) bool { return errors.Is(err, windows.ERROR_LOCK_VIOLATION) }
