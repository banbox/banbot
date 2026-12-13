package config

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/fsx"
)

// GetDataDir returns the data directory named by the BanDataDir environment variable. It keeps no state:
// every run resolves its own directory from its LoadOptions (ResolveDataDir) and carries it in its Spec.
func GetDataDir() string {
	dir := ResolveDataDir("")
	if dir == "" {
		panic("env `BanDataDir` or args `-datadir` is required")
	}
	return dir
}

// GetDataDirSafe is GetDataDir that returns "" when the environment variable is not set.
func GetDataDirSafe() string { return ResolveDataDir("") }

// ResolveDataDir returns an absolute data directory from an explicit value or the BanDataDir environment
// variable. It reads and writes no package state.
func ResolveDataDir(explicit string) string {
	value := strings.TrimSpace(explicit)
	if value == "" {
		value = strings.TrimSpace(os.Getenv("BanDataDir"))
	}
	if value == "" {
		return ""
	}
	absPath, err := filepath.Abs(value)
	if err != nil {
		panic(err)
	}
	return strings.TrimSpace(absPath)
}

func GetLogsDir() string {
	logDir := filepath.Join(GetDataDir(), "logs")
	err := fsx.EnsureDir(logDir, 0755)
	if err != nil {
		panic(err)
	}
	return logDir
}

// GetStratDir returns the strategy directory named by the BanStratDir environment variable ("" when unset).
func GetStratDir() string { return getEnvPath("BanStratDir") }

func getEnvPath(key string) string {
	envVal := strings.TrimSpace(os.Getenv(key))
	if envVal == "" {
		return ""
	}
	absPath, err := filepath.Abs(envVal)
	if err != nil {
		panic(err)
	}
	return strings.TrimSpace(absPath)
}

func ParsePath(path string) string {
	if strings.HasPrefix(path, "$") {
		path = strings.TrimLeft(path, "$\\/")
		return filepath.Join(GetDataDir(), path)
	} else if strings.HasPrefix(path, "@") {
		path = strings.TrimLeft(path, "@\\/")
		return filepath.Join(GetDataDir(), path)
	}
	return path
}
