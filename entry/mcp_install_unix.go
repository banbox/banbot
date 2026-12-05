//go:build unix

package entry

import (
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

func openMCPConfigFile(_ *os.Root, dir *os.File, name string) (*os.File, error) {
	// A nonblocking open also handles a FIFO swapped in after Lstat.
	fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	runtime.KeepAlive(dir)
	if err != nil {
		return nil, &os.PathError{Op: "openat", Path: name, Err: err}
	}
	return os.NewFile(uintptr(fd), name), nil
}
