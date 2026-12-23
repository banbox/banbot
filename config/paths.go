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

// ScriptDirEnv names the environment variable that gives one robot its own script directory.
const ScriptDirEnv = "BanScriptDir"

// ResolveScriptDir is the directory of the script store, activations, ctx.state and pre-authorization rules:
// BanScriptDir when set, else <dataDir>/scripts. A host that runs robots of different owners on one data dir must
// set BanScriptDir per robot. It is an environment variable rather than a config key so that the robot's own
// configuration cannot point it at another robot's scripts.
func ResolveScriptDir(dataDir string) string {
	value := strings.TrimSpace(os.Getenv(ScriptDirEnv))
	if value == "" {
		return filepath.Join(dataDir, "scripts")
	}
	absPath, err := filepath.Abs(value)
	if err != nil {
		panic(err)
	}
	return absPath
}
