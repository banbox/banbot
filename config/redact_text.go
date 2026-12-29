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
//   - the value of every key whose name holds a credential (SecretKey: secret, password, passphrase, pwd,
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
// Only values are masked: key names, key order, nesting (maps, lists, lists of maps, flow style), anchors and
// aliases, and comments are kept, so the output parses to the same key paths as the input. A comment that holds a
// `key: value` line with a credential key (a commented-out setting) is masked like the setting itself. A value
// that is an alias to a credential masks the anchored value too.
//
// Text that does not parse as YAML is redacted by a structural line pass (redactLines) that tracks nesting by
// indentation and masks every line below a credential key or block, so it fails closed: the input is never
// returned as is (except text without any key line or credential-like value).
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
		return redactLines(text)
	}
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	for _, doc := range docs {
		redactNode(doc, nil)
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
	// paramPattern matches a credential passed as a parameter of a connection string or URL query
	// (`...;password=x;`, `?token=x`).
	paramPattern = regexp.MustCompile(`(?i)\b(password|passwd|pwd|secret|token|api_?key|access_token|access_key|auth|signature|key)=([^;&\s"'<$]+)`)
)

// embedsCredential reports whether a value carries a credential inside it, whatever its key.
func embedsCredential(value string) bool {
	return userinfoPattern.MatchString(value) || paramPattern.MatchString(value)
}

// maskEmbedded masks only the credential parts inside a line of free text.
func maskEmbedded(text string) string {
	return paramPattern.ReplaceAllString(userinfoPattern.ReplaceAllString(text, redactedValue+"@"), "${1}="+redactedValue)
}

// redactBlockPaths are the keys whose whole subtree is redacted, keyed by their path from the document root
// ("*" matches one map key).
var redactBlockPaths = [][]string{
	{"mail"}, {"venues"}, {"accounts", "*", "prod"}, {"accounts", "*", "test"}, {"markets", "*", "options"},
	{"api_server", "mcp", "gateway_read"}, {"api_server", "mcp", "gateway_link"},
	{"llm_models", "*", "base_url"}, // may name a private gateway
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

// secretChild reports whether the value of key under the mapping at path is redacted as a whole (a credential key,
// a DSN or webhook, a credential block, a channel credential or a database URL).
func secretChild(path []string, key string) bool {
	child := append(path[:len(path):len(path)], key)
	return SecretKey(key) || dsnKey(key) || pathIs(child, redactBlockPaths) ||
		channelChild(path) && channelSecretKey(key) ||
		len(child) == 2 && child[0] == "database" && (key == "url" || key == "sid_registry_url")
}

func redactNode(n *yaml.Node, path []string) {
	redactComments(n)
	switch n.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, c := range n.Content {
			redactNode(c, path)
		}
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			k, val := n.Content[i], n.Content[i+1]
			redactComments(k)
			if secretChild(path, k.Value) {
				redactSubtree(val, map[*yaml.Node]bool{})
				continue
			}
			redactNode(val, append(path[:len(path):len(path)], k.Value))
		}
	case yaml.ScalarNode:
		if embedsCredential(n.Value) {
			redactScalar(n)
		}
	}
}

// redactSubtree masks every scalar value below n (a mapping or sequence value of a secret key hides all it
// holds). Mapping keys are kept. An alias masks the node it points to.
func redactSubtree(n *yaml.Node, seen map[*yaml.Node]bool) {
	if seen[n] {
		return
	}
	seen[n] = true
	redactComments(n)
	switch n.Kind {
	case yaml.ScalarNode:
		redactScalar(n)
	case yaml.AliasNode:
		if n.Alias != nil {
			redactSubtree(n.Alias, seen)
		}
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			redactComments(n.Content[i])
			redactSubtree(n.Content[i+1], seen)
		}
	default:
		for _, c := range n.Content {
			redactSubtree(c, seen)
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

// RedactComments masks the commented-out credential lines attached to node and to its mapping keys.
func RedactComments(node *yaml.Node) {
	redactComments(node)
	if node.Kind == yaml.MappingNode {
		for i := 0; i < len(node.Content); i += 2 {
			redactComments(node.Content[i])
		}
	}
}

// redactComments masks credential `key: value` lines inside the comments attached to n.
func redactComments(n *yaml.Node) {
	n.HeadComment = redactCommentText(n.HeadComment)
	n.LineComment = redactCommentText(n.LineComment)
	n.FootComment = redactCommentText(n.FootComment)
}

func redactCommentText(c string) string {
	if c == "" {
		return c
	}
	lines := strings.Split(c, "\n")
	for i, line := range lines {
		lines[i] = redactCommentLine(line)
	}
	return strings.Join(lines, "\n")
}

// redactCommentLine masks a comment line (leading `#`) that reads `key: value` with a credential key or value.
func redactCommentLine(line string) string {
	body := strings.TrimLeft(line, "# \t")
	if body == "" {
		return line
	}
	prefix := line[:len(line)-len(body)]
	if m := lineKeyValue.FindStringSubmatch(body); m != nil {
		if v := strings.TrimSpace(m[6]); v != "" && lineSecret(m[3], v) {
			return prefix + m[1] + m[2] + m[3] + m[4] + m[5] + maskKeepingPlaceholders(strings.Trim(v, `"'`))
		}
		return line
	}
	return maskEmbedded(line)
}

// lineSecret reports whether a `key: value` line outside any known structure is redacted by key name or value.
func lineSecret(key, value string) bool {
	return SecretKey(key) || dsnKey(key) || channelSecretKey(key) && strings.ToLower(key) != "key" ||
		embedsCredential(value)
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

var lineKeyValue = regexp.MustCompile(`^(\s*(?:-\s+)*)(["']?)([^\s:#"'\-][^:#"']*?|-[^\s:#"'][^:#"']*?)(["']?)(\s*:(?:\s+|$))(.*)$`)

// flowPair matches a `key: value` pair inside a flow mapping on one line.
var flowPair = regexp.MustCompile(`([A-Za-z0-9_.\-]+)(\s*:\s*)([^,{}\[\]]+)`)

type lineFrame struct {
	indent int
	key    string
}

// redactLines redacts a document that does not parse as YAML, line by line, and fails closed: nesting is tracked by
// indentation, the value of a `key: value` line whose key names a credential, a DSN or a webhook (under the same
// rules as the parsed path) is masked, and so is every line nested below such a key or below a credential block
// (a continuation of a multi-line, folded or flow value included); keys are kept. Any value that embeds
// `user:password@` credentials is masked, and so are credential pairs of a flow mapping on one line.
func redactLines(text string) string {
	lines := strings.Split(text, "\n")
	var stack []lineFrame
	maskBelow := -1 // lines indented deeper than this belong to a masked value
	for i, line := range lines {
		cr := ""
		if strings.HasSuffix(line, "\r") {
			line, cr = line[:len(line)-1], "\r"
		}
		trimmed := strings.TrimSpace(line)
		indent := len(line) - len(strings.TrimLeft(line, " \t"))
		if trimmed == "" {
			lines[i] += ""
			continue
		}
		if maskBelow >= 0 {
			if indent > maskBelow {
				lines[i] = maskLine(line, trimmed, indent) + cr
				continue
			}
			maskBelow = -1
		}
		if strings.HasPrefix(trimmed, "#") {
			lines[i] = redactCommentLine(line) + cr
			continue
		}
		m := lineKeyValue.FindStringSubmatch(line)
		if m == nil {
			lines[i] = redactLooseLine(line) + cr
			continue
		}
		key, value := m[3], strings.TrimSpace(m[6])
		keyIndent := len(m[1])
		for len(stack) > 0 && stack[len(stack)-1].indent >= keyIndent {
			stack = stack[:len(stack)-1]
		}
		path := make([]string, len(stack))
		for j, f := range stack {
			path[j] = f.key
		}
		if secretChild(path, key) || lineSecret(key, value) && value != "" && !strings.HasPrefix(value, "#") {
			if value != "" && !strings.HasPrefix(value, "#") {
				value = maskKeepingPlaceholders(strings.Trim(value, `"'`))
			}
			lines[i] = m[1] + m[2] + key + m[4] + m[5] + value + cr
			maskBelow = keyIndent
			continue
		}
		if value == "" || strings.HasPrefix(value, "#") {
			stack = append(stack, lineFrame{keyIndent, key})
		} else if strings.ContainsAny(value[:1], "{[") {
			lines[i] = m[1] + m[2] + key + m[4] + m[5] + redactFlow(m[6]) + cr
		}
	}
	return strings.Join(lines, "\n")
}

// maskLine masks one line below a masked key: `key: value` keeps its key, `- item` keeps the dash, anything else
// (a continuation line) is replaced.
func maskLine(line, trimmed string, indent int) string {
	lead := line[:indent]
	if strings.HasPrefix(trimmed, "#") {
		return lead + "# " + redactedValue
	}
	if m := lineKeyValue.FindStringSubmatch(line); m != nil {
		if v := strings.TrimSpace(m[6]); v != "" {
			return m[1] + m[2] + m[3] + m[4] + m[5] + maskKeepingPlaceholders(strings.Trim(v, `"'`))
		}
		return line
	}
	dash := ""
	for strings.HasPrefix(trimmed, "- ") || trimmed == "-" {
		dash += "- "
		trimmed = strings.TrimSpace(strings.TrimPrefix(trimmed, "-"))
	}
	if trimmed == "" {
		return lead + strings.TrimRight(dash, " ")
	}
	return lead + dash + maskKeepingPlaceholders(strings.Trim(trimmed, `"'`))
}

// redactLooseLine handles a line that is not `key: value` (a list item, a continuation): embedded credentials and
// credential pairs of a flow mapping are masked.
func redactLooseLine(line string) string {
	if strings.ContainsAny(line, "{") {
		line = redactFlow(line)
	}
	return maskEmbedded(line)
}

// redactFlow masks the credential pairs and embedded credentials of the flow collections on one line.
func redactFlow(s string) string {
	s = flowPair.ReplaceAllStringFunc(s, func(pair string) string {
		m := flowPair.FindStringSubmatch(pair)
		if lineSecret(m[1], strings.TrimSpace(m[3])) {
			return m[1] + m[2] + maskKeepingPlaceholders(strings.Trim(strings.TrimSpace(m[3]), `"'`))
		}
		return pair
	})
	return maskEmbedded(s)
}
