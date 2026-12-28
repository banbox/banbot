package childenv

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
)

// goSettings are the operator's Go settings a build keeps. `go env` also reads what `go env -w` stored under the real
// HOME that the build no longer sees.
var goSettings = []string{
	"GOROOT", "GOPATH", "GOCACHE", "GOMODCACHE", "GOFLAGS", "GOPROXY", "GOSUMDB", "GONOSUMDB", "GONOPROXY", "GOPRIVATE",
	"GOINSECURE", "GOTOOLCHAIN", "GOWORK", "CGO_ENABLED", "CC", "CXX",
}

// Build is the environment of a go command that builds the project in dir: the operator's Go settings and caches,
// with HOME in a directory banbot owns (<user cache>/banbot-build), so netrc, git and ssh configuration are not found.
func Build(dir string) ([]string, error) {
	cache, err := os.UserCacheDir()
	if err != nil {
		cache = os.TempDir()
	}
	home := filepath.Join(cache, "banbot-build", "home")
	if err := os.MkdirAll(home, 0o700); err != nil {
		return nil, err
	}
	parent := Filter(os.Environ(), baseNames, proxyNames, goSettings,
		[]string{"HOME", "USERPROFILE", "LOCALAPPDATA", "APPDATA", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "GOENV"})
	query := exec.Command("go", append([]string{"env", "-json"}, goSettings...)...)
	query.Dir = dir
	Exact(query, parent)
	settings := map[string]string{}
	if out, err := query.Output(); err == nil {
		_ = json.Unmarshal(out, &settings)
	}
	env := Filter(os.Environ(), baseNames, proxyNames, goSettings)
	for _, name := range goSettings {
		if v := settings[name]; v != "" {
			env = Set(env, name+"="+v)
		}
	}
	return Set(env, append(homePairs(home), "GOENV=off", "GOAUTH=off", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0")...), nil
}
