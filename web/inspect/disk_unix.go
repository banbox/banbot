//go:build darwin || dragonfly || freebsd || linux

package inspect

import (
	"errors"

	"golang.org/x/sys/unix"
)

func diskFreePercent(path string) (float64, error) {
	var fs unix.Statfs_t
	if err := unix.Statfs(path, &fs); err != nil {
		return 0, err
	}
	if fs.Blocks == 0 {
		return 0, errors.New("filesystem capacity unavailable")
	}
	return 100 * max(0, float64(fs.Bavail)) / float64(fs.Blocks), nil
}
