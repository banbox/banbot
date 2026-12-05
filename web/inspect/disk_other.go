//go:build !darwin && !dragonfly && !freebsd && !linux

package inspect

import "errors"

func diskFreePercent(string) (float64, error) {
	return 0, errors.New("filesystem capacity unsupported")
}
