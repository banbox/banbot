package config

import (
	"bytes"
	"io"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// RedactConfigText redacts a configuration document for display: every value that holds a credential, a DSN, a webhook
// URL or a recipient is replaced by "<redacted>", whatever the document's validity. Hosts call it on input they
// are about to show or log, including input that fails validation, so it needs nothing but YAML syntax (JSON
// is YAML) and falls back to a line-by-line pass when the text does not parse.
//
// What is redacted follows the rules Desensitize applies to a loaded config, applied to the raw document:
//
//   - the value of every key whose name holds a credential (secretKeyName: secret, password, passphrase, pwd,
//     token, api key, access key, private key; `*_env` and `*_file` keys name where a credential is read from and
//     are kept), at any depth and also for keys the schema does not know;
//   - the whole blocks that may carry credentials: `mail`, `venues`, `accounts.<a>.prod|test`, `markets.<m>.options`,
//     `api_server.mcp.gateway_read|gateway_link`;
//   - the credential and recipient keys of notification channels (`rpc_channels.<c>`, `accounts.<a>.rpc_channels.<c>`:
//     channelSecretKey, including url, webhook, proxy and chat/corp/agent ids);
//   - DSNs and webhook URLs: the keys `database.url`, `database.sid_registry_url`, any key named or ending in
//     `dsn` or containing `webhook`, and any string value that embeds `user:password@` credentials.
//
// A ${VAR} placeholder holds no secret and is kept: a redacted value that consists of placeholders stays as they
// are (a default after `:-` is replaced), a mixed value keeps its placeholders between "<redacted>" markers.
// Comments and key order are kept; the output is YAML.
func RedactConfigText(text string) string {
	dec := yaml.NewDecoder(strings.NewReader(text))
	var docs []*yaml.Node
	for {
		var doc yaml.Node
		err := dec.Decode(&doc)
		if err == io.EOF {
			break
		}
		if err != nil {
			return redactLines(text)
		}
		docs = append(docs, &doc)
	}
	if len(docs) == 0 {
		return text
	}
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	for _, doc := range docs {
		redactNode(doc, nil, false)
		if err := enc.Encode(doc); err != nil {
			return redactLines(text)
		}
	}
	if err := enc.Close(); err != nil {
		return redactLines(text)
	}
	return out.String()
}

var (
	envPlaceholder = regexp.MustCompile(`\$\{[A-Za-z_][A-Za-z0-9_]*(?::-[^}]*)?\}`)
	// userinfoPattern matches `scheme://user:password@` credentials embedded in a value.
	userinfoPattern = regexp.MustCompile(`(?i)[a-z][a-z0-9+.-]*://[^\s/@:]*:[^\s/@]+@`)
)

// redactBlockKeys are the keys whose whole subtree is redacted, keyed by their path from the document root
// ("*" matches one map key).
var redactBlockPaths = [][]string{
	{"mail"}, {"venues"}, {"accounts", "*", "prod"}, {"accounts", "*", "test"}, {"markets", "*", "options"},
	{"api_server", "mcp", "gateway_read"}, {"api_server", "mcp", "gateway_link"},
}

// channelPaths are the paths of the mappings whose children are notification channels.
var channelPaths = [][]string{{"rpc_channels"}, {"accounts", "*", "rpc_channels"}}

func pathIs(path []string, patterns [][]string) bool {
	for _, p := range patterns {
		if len(p) != len(path) {
			continue
		}
		match := true
		for i := range p {
			if p[i] != "*" && p[i] != path[i] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// dsnKey reports whether a key names a DSN or a webhook.
func dsnKey(key string) bool {
	k := strings.ToLower(key)
	return k == "dsn" || strings.HasSuffix(k, "_dsn") || strings.Contains(k, "webhook")
}

func redactNode(n *yaml.Node, path []string, all bool) {
	switch n.Kind {
	case yaml.DocumentNode:
		for _, c := range n.Content {
			redactNode(c, path, all)
		}
	case yaml.SequenceNode:
		for _, c := range n.Content {
			redactNode(c, path, all)
		}
	case yaml.MappingNode:
		inChannel := len(path) > 0 && pathIs(path[:len(path)-1], channelPaths)
		for i := 0; i+1 < len(n.Content); i += 2 {
			key, val := n.Content[i].Value, n.Content[i+1]
			child := append(path[:len(path):len(path)], key)
			secret := all || secretKeyName(key) || dsnKey(key) || pathIs(child, redactBlockPaths) ||
				inChannel && channelSecretKey(key) ||
				len(child) == 2 && child[0] == "database" && (key == "url" || key == "sid_registry_url")
			if secret {
				redactSubtree(val)
				continue
			}
			redactNode(val, child, false)
		}
	case yaml.ScalarNode:
		if all {
			redactScalar(n)
		} else if userinfoPattern.MatchString(n.Value) {
			redactScalar(n)
		}
	}
}

// redactSubtree redacts every scalar below n (a mapping or sequence value of a secret key hides all it holds).
func redactSubtree(n *yaml.Node) {
	switch n.Kind {
	case yaml.ScalarNode:
		redactScalar(n)
	case yaml.AliasNode:
	default:
		for _, c := range n.Content {
			if n.Kind == yaml.MappingNode && c == n.Content[0] {
				continue
			}
			redactSubtree(c)
		}
	}
}

func redactScalar(n *yaml.Node) {
	if n.Value == "" || n.Tag == "!!null" {
		return
	}
	n.Value = maskKeepingPlaceholders(n.Value)
	n.Tag, n.Style = "!!str", 0
}

// maskKeepingPlaceholders replaces the literal parts of s by "<redacted>" and keeps its ${VAR} placeholders
// (a default value after `:-` is a literal and is replaced).
func maskKeepingPlaceholders(s string) string {
	locs := envPlaceholder.FindAllStringIndex(s, -1)
	if len(locs) == 0 {
		return redactedValue
	}
	var b strings.Builder
	last := 0
	literal := func(part string) {
		if strings.TrimSpace(part) != "" {
			b.WriteString(redactedValue)
		}
	}
	for _, loc := range locs {
		literal(s[last:loc[0]])
		ref := s[loc[0]:loc[1]]
		if name, _, hasDef := strings.Cut(ref[2:len(ref)-1], ":-"); hasDef {
			ref = "${" + name + ":-" + redactedValue + "}"
		}
		b.WriteString(ref)
		last = loc[1]
	}
	literal(s[last:])
	return b.String()
}

var lineKeyValue = regexp.MustCompile(`^(\s*(?:-\s+)?)(["']?)([^\s:#"'][^:#"']*?)(["']?)(\s*:\s*)(.*)$`)

// redactLines redacts a document that does not parse as YAML, line by line: the value of a `key: value` line whose
// key names a credential, a DSN or a webhook, and any value that embeds `user:password@` credentials. Blocks cannot
// be recognised without structure, so a key holding a nested block redacts its first line only; the nested keys are
// judged by their own names.
func redactLines(text string) string {
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		m := lineKeyValue.FindStringSubmatch(line)
		if m == nil {
			if userinfoPattern.MatchString(line) {
				lines[i] = userinfoPattern.ReplaceAllString(line, "<redacted>@")
			}
			continue
		}
		key, value := m[3], strings.TrimSpace(m[6])
		if value == "" || strings.HasPrefix(value, "#") {
			continue
		}
		if secretKeyName(key) || dsnKey(key) || channelSecretKey(key) && strings.ToLower(key) != "key" || userinfoPattern.MatchString(value) {
			lines[i] = m[1] + m[2] + key + m[4] + m[5] + maskKeepingPlaceholders(strings.Trim(value, `"'`))
		}
	}
	return strings.Join(lines, "\n")
}
