//go:build !unix

package cliui

import (
	"errors"
	"os"
)

// DupProgressFD is unsupported without POSIX descriptors; callers fall back to stdout.
func DupProgressFD(int) (*os.File, error) {
	return nil, errors.New("inherited progress descriptors need a unix platform")
}
