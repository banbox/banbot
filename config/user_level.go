package config

import (
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/banbox/banbot/pkg/textx"
)

// A configuration split across two levels keeps credentials out of the file users edit:
//
//	user level    markets, run_policy, data, execution ... (strategy, policy and data choices)
//	worker level  venues, accounts, database, notification channels (credentials and account bindings),
//	              kept in the worker's config.local.yml or supplied as ${VAR} references
//
// With LoadOptions.UserLevel the loader treats every --config file and the inline document as user-level and
// reports each literal credential in one as warning secret_in_user_config.

// secretKeyPattern matches the key names that hold a credential, after separators are removed.
var secretKeyPattern = regexp.MustCompile(`secret|passw(or)?d|passphrase|pwd|token|apikey|appkey|signerkey|accesskey|privatekey|authorization|cookie|credential|creds$`)

var keySeparators = strings.NewReplacer("_", "", "-", "", ".", "")

// SecretKey reports whether a key name holds a credential. It is the one rule of the editors, the setup page,
// redaction and log scrubbing. `*_env` and `*_file` keys name where the credential is read from, so they hold
// none.
func SecretKey(key string) bool {
	k := strings.ToLower(key)
	if strings.HasSuffix(k, "_env") || strings.HasSuffix(k, "_file") {
		return false
	}
	return secretKeyPattern.MatchString(keySeparators.Replace(k))
}

// userLevelSecrets lists the literal credentials of one user-level layer. A value that came out of a ${VAR}
// reference is not a literal and is never reported.
func userLevelSecrets(layer map[string]any, envPaths map[string]bool, source string) []Issue {
	var found []string
	var walk func(path, key string, v any)
	walk = func(path, key string, v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, child := range x {
				walk(joinPath(path, k), k, child)
			}
		case []any:
			for i, child := range x {
				walk(fmt.Sprintf("%s[%d]", path, i), key, child)
			}
		case string:
			if x == "" || envPaths[path] {
				return
			}
			if literalCredential(path, key, x) {
				found = append(found, path)
			}
		}
	}
	walk("", "", layer)
	sort.Strings(found)
	issues := make([]Issue, len(found))
	for i, field := range found {
		issues[i] = Issue{Code: CodeSecretInUserConfig, Field: field, Severity: SeverityWarning,
			Message: fmt.Sprintf("%s: %s holds a literal credential in a user-level config file; move it to the worker's config.local.yml or reference an environment variable with ${VAR}",
				filepath.Base(source), field)}
	}
	return issues
}

func literalCredential(path, key, value string) bool {
	if SecretKey(key) {
		return true
	}
	// every value of an account credential block (prod/test) is a secret, except the uid identifier
	parts := strings.Split(path, ".")
	if len(parts) >= 4 && parts[0] == "accounts" && (parts[2] == "prod" || parts[2] == "test") && key != "uid" {
		return true
	}
	// a URL with embedded credentials: database.url, proxies, webhooks
	return textx.MaskDBUrl(value) != value
}
