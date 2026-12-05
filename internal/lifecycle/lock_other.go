//go:build !windows && !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package lifecycle

import (
	"errors"
	"os"
)

func lockFile(*os.File) error {
	return errors.New("lifecycle: process locking unavailable on this platform")
}
