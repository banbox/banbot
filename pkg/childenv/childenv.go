// Package childenv builds the environment of the processes banbot starts to run or build strategy code. They never
// inherit the parent's environment: they get the names listed here, the variables the configuration files refer to,
// and what the operator declares in BanChildEnvPass.
//
// This is not a filesystem sandbox: a child runs as the same user and can open any path that user can. Replacing HOME
// only removes the files found through it (~/.netrc, ~/.gitconfig, ~/.ssh, cloud credential files) from the default
// lookups of the child and of the libraries in it.
package childenv

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
)

// PassEnv names the variable with which an operator declares, comma separated, further names a child gets.
const PassEnv = "BanChildEnvPass"

// baseNames are needed to run a program and carry no credentials.
var baseNames = []string{
	"PATH", "TMPDIR", "TZ", "LANG", "LC_ALL", "LC_CTYPE", "LC_MESSAGES", "SSL_CERT_FILE", "SSL_CERT_DIR", "GOMAXPROCS",
	"GOMEMLIMIT", "SystemRoot", "windir", "TEMP", "TMP", "ComSpec", "PATHEXT",
}

// controlNames are banbot's own settings that hold paths and switches, not credentials.
var controlNames = []string{"BanDataDir", "BanStratDir", "BanScriptDir", "BanScriptManaged", "BANBOT_ERROR_FORMAT", "BANBOT_VERIFY_VALUE", "BANBOT_PLAN_HISTORY_KEEP"}

// proxyNames are the outbound proxy settings; a proxy URL may carry a user and password.
var proxyNames = []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "all_proxy", "no_proxy"}

// Filter keeps the entries of environ whose name is in one of the lists. The result is never nil, so assigning it to
// exec.Cmd.Env never means "inherit everything".
func Filter(environ []string, lists ...[]string) []string {
	out := []string{}
	for _, kv := range environ {
		name, _, ok := strings.Cut(kv, "=")
		if ok && slices.ContainsFunc(lists, func(list []string) bool { return slices.Contains(list, name) }) {
			out = append(out, kv)
		}
	}
	return out
}

// Strategy is the environment of a process that runs strategy code; refs are the names its configuration refers to
// (ConfigRefs). It has no HOME (see Isolate).
func Strategy(refs ...string) []string {
	var pass []string
	for _, name := range strings.Split(os.Getenv(PassEnv), ",") {
		pass = append(pass, strings.TrimSpace(name))
	}
	return Filter(os.Environ(), baseNames, controlNames, proxyNames, pass, refs)
}

// Set replaces or adds name=value pairs in env.
func Set(env []string, pairs ...string) []string {
	out := slices.Clone(env)
	for _, pair := range pairs {
		name, _, _ := strings.Cut(pair, "=")
		out = slices.DeleteFunc(out, func(kv string) bool { return strings.HasPrefix(kv, name+"=") })
		out = append(out, pair)
	}
	if out == nil {
		out = []string{}
	}
	return out
}

func homePairs(dir string) []string {
	if runtime.GOOS == "windows" {
		return []string{"HOME=" + dir, "USERPROFILE=" + dir}
	}
	return []string{"HOME=" + dir}
}

// Exact gives cmd exactly env, never the parent's environment.
func Exact(cmd *exec.Cmd, env []string) { cmd.Env = append([]string{}, env...) }

// Isolate gives cmd exactly env with HOME in a new empty directory. The returned function removes the directory; call
// it after the process ended.
func Isolate(cmd *exec.Cmd, env []string) (func(), error) {
	dir, err := os.MkdirTemp("", "ban-home-*")
	if err != nil {
		return nil, err
	}
	cmd.Env = Set(env, homePairs(dir)...)
	return func() { _ = os.RemoveAll(dir) }, nil
}

var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)`)

// ConfigRefs lists the variables referred to as ${NAME} by the configuration a child of these arguments loads: the
// YAML files of the data directory and the files named after -config / --config (`@` and `$` start a path in the data
// directory). The files belong to the operator, whose command line would expand the same references.
func ConfigRefs(dataDir string, args ...string) []string {
	var files []string
	if dataDir != "" {
		for _, pattern := range []string{"*.yml", "*.yaml"} {
			matches, _ := filepath.Glob(filepath.Join(dataDir, pattern))
			files = append(files, matches...)
		}
	}
	for i, arg := range args {
		name, value, joined := strings.Cut(arg, "=")
		if name != "-config" && name != "--config" {
			continue
		}
		if !joined {
			if i+1 >= len(args) {
				continue
			}
			value = args[i+1]
		}
		if value != "" && (value[0] == '@' || value[0] == '$') {
			value = filepath.Join(dataDir, strings.TrimLeft(value[1:], `/\`))
		}
		files = append(files, value)
	}
	var refs []string
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			continue
		}
		for _, m := range envRef.FindAllSubmatch(data, -1) {
			if name := string(m[1]); !slices.Contains(refs, name) {
				refs = append(refs, name)
			}
		}
	}
	return refs
}
