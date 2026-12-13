//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package store

import (
	"os"

	"golang.org/x/sys/unix"
)


func lockStoreFile(file *os.File) error   { return unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB) }

func unlockStoreFile(file *os.File) error { return unix.Flock(int(file.Fd()), unix.LOCK_UN) }
