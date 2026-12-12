//go:build !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package deploy

import (
	"errors"
	"os"
)

func acquireDeployLease(*os.Root) (*os.File, error) {
	return nil, errors.New("managed deployments are unavailable on this platform")
}
