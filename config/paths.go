package config

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/fsx"
)

func GetDataDir() string {
	if DataDir == "" {
		DataDir = ResolveDataDir("")
		if DataDir == "" {
			panic("env `BanDataDir` or args `-datadir` is required")
		}
	}
	return DataDir
}

func GetDataDirSafe() string {
	if DataDir == "" {
		DataDir = ResolveDataDir("")
	}
	return DataDir
}

// ResolveDataDir returns an absolute data directory from an explicit value or
// the BanDataDir environment variable. It does not read or mutate the legacy
// package-level DataDir, so runtime composition can resolve directories
// without installing process-wide configuration.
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

func GetStratDir() string {
	if stratDir == "" {
		stratDir = getEnvPath("BanStratDir")
	}
	return stratDir
}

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
