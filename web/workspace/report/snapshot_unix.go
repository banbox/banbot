//go:build unix

package report

import "golang.org/x/sys/unix"

// A replacement between Lstat and OpenFile must not block the reader.
const snapshotOpenFlags = unix.O_RDONLY | unix.O_NONBLOCK | unix.O_NOFOLLOW
