//go:build !windows

package inspect

import (
	"os"
	"path/filepath"
)

func publishAlertState(source, target string) error {
	dir, err := os.Open(filepath.Dir(target))
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := os.Rename(source, target); err != nil {
		return err
	}
	return dir.Sync()
}
