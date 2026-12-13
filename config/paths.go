package config

import (
	"os"
	"path/filepath"
	"strings"
)

// ResolveDataDir returns an absolute data directory from an explicit value (the --datadir flag, carried in
// LoadOptions/Spec) or, when that is empty, the BanDataDir environment variable. It reads and writes no package
// state; callers pass the resolved directory down instead of re-reading the environment.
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
