package config

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

// The views of a configuration document that must stay usable (the editor, drafts, the preflight) mask single
// values rather than whole blocks. SecretScalar is the one rule they all apply; MaskSecrets rewrites a document
// with it and keeps every other byte.

// errMaskUnsupported means a document can not be masked in place; callers fall back to RedactConfigText.
var errMaskUnsupported = errors.New("configuration cannot be masked in place")

// SecretScalar reports whether the value reached by the mapping keys of path (sequence positions omitted) is a
// credential: a key that names one, a DSN or webhook, a notification channel credential or recipient, an account
// credential block, venue and market options, gateway credentials, or a value embedding `user:password@`.
// A value made of ${VAR} references without a default holds nothing and is never secret.
func SecretScalar(path []string, value string) bool {
	if value == "" || envOnly(value) {
		return false
	}
	if len(path) == 4 && accountUID(path[:3], path[3]) {
		return false
	}
	for i, key := range path {
		if secretSegment(path[:i], key) || vendorBlock(append(slices.Clip(path[:i]), key)) {
			return true
		}
	}
	return userinfoPattern.MatchString(value)
}

// scrubSecret is SecretScalar for scrubbing free text, where every match is replaced wherever it appears: inside
// venue and market options only credential keys and the login name count, so that option values such as
// `linear` are not turned into `***` in every log line.
func scrubSecret(path []string, value string) bool {
	if value == "" || envOnly(value) {
		return false
	}
	if len(path) == 4 && accountUID(path[:3], path[3]) {
		return false
	}
	for i, key := range path {
		if secretSegment(path[:i], key) {
			return true
		}
	}
	vendorOption := len(path) > 2 && (path[0] == "venues" || path[0] == "markets" && path[2] == "options")
	return vendorOption && strings.EqualFold(path[len(path)-1], "username") || userinfoPattern.MatchString(value)
}

// vendorBlock reports whether path is a block of free-form venue or market options, which may carry credentials
// under any key.
func vendorBlock(path []string) bool {
	return len(path) == 3 && path[0] == "venues" && path[2] != "fees" || pathIs(path, [][]string{{"markets", "*", "options"}})
}

// accountUID reports the account id of a credential block: it identifies the account and is not a secret.
func accountUID(block []string, key string) bool {
	return key == "uid" && (pathIs(block, [][]string{{"accounts", "*", "prod"}, {"accounts", "*", "test"}}))
}

func envOnly(value string) bool {
	return !strings.Contains(value, ":-") && envPlaceholder.MatchString(value) &&
		strings.TrimSpace(envPlaceholder.ReplaceAllString(value, "")) == ""
}

func secretSegment(parent []string, key string) bool {
	child := append(slices.Clip(parent), key)
	if SecretKey(key) || dsnKey(key) || channelChild(parent) && channelSecretKey(key) {
		return true
	}
	if len(child) == 2 {
		return child[0] == "database" && (key == "url" || key == "sid_registry_url") || child[0] == "mail" && key == "username"
	}
	return pathIs(child, [][]string{{"accounts", "*", "prod"}, {"accounts", "*", "test"},
		{"api_server", "mcp", "gateway_read"}, {"api_server", "mcp", "gateway_link"}})
}

// channelChild reports whether the keys of the mapping at path are those of one notification channel: an entry of
// a channel map (`rpc_channels.<c>`) or of an account's channel list.
func channelChild(path []string) bool {
	return pathIs(path, channelPaths) || len(path) > 0 && pathIs(path[:len(path)-1], channelPaths)
}

// SecretMarker starts the placeholder MaskConfigFile puts where a value was.
const SecretMarker = "<secret:"

// ErrSecretPlaceholder means an edited document holds a placeholder whose credential can not be restored.
var ErrSecretPlaceholder = errors.New("a credential placeholder can not be restored; reload the file and edit it again")

// markerKey makes placeholders unguessable from the values they stand for; they live as long as the process.
var markerKey = func() []byte {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return key
}()

func secretMarker(raw string) string {
	mac := hmac.New(sha256.New, markerKey)
	mac.Write([]byte(raw))
	return fmt.Sprintf("%s%x>", SecretMarker, mac.Sum(nil)[:8])
}

func maskConfigFile(text string) (string, map[string]string, error) {
	table := map[string]string{}
	masked, err := MaskSecrets(text, func(raw string) string {
		marker := secretMarker(raw)
		table[marker] = raw
		return marker
	})
	return masked, table, err
}

// MaskConfigFile is the view of a configuration file shown to an editor: each credential is replaced by a
// placeholder that RestoreConfigFile turns back into it. A document that can not be masked in place is
// redacted as a whole (RedactConfigText) and then can not be saved over its credentials.
func MaskConfigFile(text string) string {
	masked, _, err := maskConfigFile(text)
	if err != nil {
		return RedactConfigText(text)
	}
	return masked
}

// RestoreConfigFile puts the credentials of current, the file the edited text was read from, back into it. A
// placeholder that is unknown, or that moved to a key that would show the credential, is refused.
func RestoreConfigFile(edited, current string) (string, error) {
	if !strings.Contains(edited, SecretMarker) {
		if strings.Contains(edited, redactedValue) && !strings.Contains(current, redactedValue) {
			return "", ErrSecretPlaceholder
		}
		return edited, nil
	}
	shown, table, err := maskConfigFile(current)
	if err != nil {
		return "", ErrSecretPlaceholder
	}
	var used []string
	for marker, raw := range table {
		if !strings.Contains(edited, marker) {
			continue
		}
		for _, quoted := range []string{`"` + marker + `"`, "'" + marker + "'", marker} {
			edited = strings.ReplaceAll(edited, quoted, raw)
		}
		used = append(used, strings.Trim(raw, `"' `))
	}
	if strings.Contains(edited, SecretMarker) {
		return "", ErrSecretPlaceholder
	}
	visible, _, err := maskConfigFile(edited)
	if err != nil {
		return "", ErrSecretPlaceholder
	}
	for _, value := range used {
		if len(value) >= 6 && strings.Contains(visible, value) && !strings.Contains(shown, value) {
			return "", ErrSecretPlaceholder
		}
	}
	return edited, nil
}

// SecretStrings lists the credential values of the configuration (see scrubSecret), for scrubbing free-form text
// such as log lines. Values shorter than 6 bytes are skipped: replacing them would damage unrelated text.
func (c *Config) SecretStrings() []string {
	if c == nil {
		return nil
	}
	data, err := c.DumpYaml()
	if err != nil {
		return nil
	}
	var values map[string]any
	if err := yaml.Unmarshal(data, &values); err != nil {
		return nil
	}
	return collectSecrets(values, 6, map[string]bool{})
}

// collectSecrets adds the strings of values that scrubSecret accepts and returns all of seen, longest first so
// that a secret which contains another one is masked whole.
func collectSecrets(values map[string]any, minLen int, seen map[string]bool) []string {
	var walk func(path []string, v any)
	walk = func(path []string, v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, child := range x {
				walk(append(slices.Clip(path), k), child)
			}
		case []any:
			for _, child := range x {
				walk(path, child)
			}
		case string:
			if len(x) >= minLen && scrubSecret(path, x) {
				seen[x] = true
			}
		case int, int64, uint64:
			// recipient ids are often written as numbers
			walk(path, fmt.Sprint(x))
		}
	}
	walk(nil, values)
	out := make([]string, 0, len(seen))
	for v := range seen {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return len(out[i]) > len(out[j]) || len(out[i]) == len(out[j]) && out[i] < out[j] })
	return out
}

type secretSpan struct{ from, to int }

// MaskSecrets replaces the source text of every secret value of a YAML document (see SecretScalar), and every
// commented-out credential line, by mark(text). All other bytes are unchanged. It returns an error when a value
// can not be located exactly; the caller must then not show the document.
func MaskSecrets(text string, mark func(raw string) string) (string, error) {
	dec := yaml.NewDecoder(strings.NewReader(text))
	var docs []*yaml.Node
	for {
		var doc yaml.Node
		err := dec.Decode(&doc)
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", err
		}
		docs = append(docs, &doc)
	}
	starts := []int{0}
	for i := range len(text) {
		if text[i] == '\n' {
			starts = append(starts, i+1)
		}
	}
	m := &masker{text: text, starts: starts, seen: map[*yaml.Node]bool{}}
	for _, doc := range docs {
		if err := m.walk(doc, nil, false, false); err != nil {
			return "", err
		}
	}
	for i, start := range starts {
		end := len(text)
		if i+1 < len(starts) {
			end = starts[i+1] - 1
		}
		line := strings.TrimRight(text[start:end], "\r")
		if strings.HasPrefix(strings.TrimSpace(line), "#") && redactCommentLine(line) != line {
			hash := start + strings.Index(line, "#") + 1
			m.spans = append(m.spans, secretSpan{hash, start + len(line)})
		}
	}
	slices.SortFunc(m.spans, func(a, b secretSpan) int { return a.from - b.from })
	var out bytes.Buffer
	last := 0
	for _, span := range m.spans {
		if span.from < last { // an alias reached the same value twice
			continue
		}
		out.WriteString(text[last:span.from])
		out.WriteString(mark(text[span.from:span.to]))
		last = span.to
	}
	out.WriteString(text[last:])
	return out.String(), nil
}

type masker struct {
	text   string
	starts []int
	spans  []secretSpan
	seen   map[*yaml.Node]bool
}

func (m *masker) walk(n *yaml.Node, path []string, secret, flow bool) error {
	switch n.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, child := range n.Content {
			if err := m.walk(child, path, secret, flow || n.Style&yaml.FlowStyle != 0); err != nil {
				return err
			}
		}
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			key := n.Content[i].Value
			hidden := (secret || secretSegment(path, key)) && !accountUID(path, key)
			if err := m.walk(n.Content[i+1], append(slices.Clip(path), key), hidden, flow || n.Style&yaml.FlowStyle != 0); err != nil {
				return err
			}
		}
	case yaml.AliasNode:
		if secret && n.Alias != nil && !m.seen[n.Alias] {
			m.seen[n.Alias] = true
			return m.walk(n.Alias, path, true, flow)
		}
	case yaml.ScalarNode:
		if n.Value == "" || n.Tag == "!!null" || n.Tag == "!!bool" || envOnly(n.Value) {
			return nil
		}
		if secret || userinfoPattern.MatchString(n.Value) {
			span, err := m.span(n, flow)
			if err != nil {
				return err
			}
			m.spans = append(m.spans, span)
		}
	}
	return nil
}

// span locates the source text of a scalar and checks that decoding it gives the scalar back.
func (m *masker) span(n *yaml.Node, flow bool) (secretSpan, error) {
	if n.Line < 1 || n.Line > len(m.starts) {
		return secretSpan{}, errMaskUnsupported
	}
	from := m.starts[n.Line-1]
	for range n.Column - 1 {
		_, size := utf8.DecodeRuneInString(m.text[from:])
		from += size
	}
	// an anchor or tag written before the value is not part of it
	for from < len(m.text) && (m.text[from] == '&' || m.text[from] == '!') {
		for from < len(m.text) && m.text[from] != ' ' && m.text[from] != '\n' {
			from++
		}
		for from < len(m.text) && m.text[from] == ' ' {
			from++
		}
	}
	to := -1
	switch {
	case n.Style&yaml.DoubleQuotedStyle != 0:
		for i := from + 1; i < len(m.text); i++ {
			if m.text[i] == '\\' {
				i++
			} else if m.text[i] == '"' {
				to = i + 1
				break
			}
		}
	case n.Style&yaml.SingleQuotedStyle != 0:
		for i := from + 1; i < len(m.text); i++ {
			if m.text[i] == '\'' {
				if i+1 < len(m.text) && m.text[i+1] == '\'' {
					i++
					continue
				}
				to = i + 1
				break
			}
		}
	case n.Style&(yaml.LiteralStyle|yaml.FoldedStyle) != 0:
		line := m.text[m.starts[n.Line-1]:]
		indent := len(line) - len(strings.TrimLeft(line, " "))
		to = from
		for next := n.Line; next < len(m.starts); next++ {
			rest := m.text[m.starts[next]:]
			if end := strings.IndexByte(rest, '\n'); end >= 0 {
				rest = rest[:end]
			}
			if strings.TrimSpace(rest) == "" {
				continue
			}
			if len(rest)-len(strings.TrimLeft(rest, " ")) <= indent {
				break
			}
			to = m.starts[next] + len(strings.TrimRight(rest, "\r"))
		}
	default:
		to = len(m.text)
		if end := strings.IndexByte(m.text[from:], '\n'); end >= 0 {
			to = from + end
		}
		if i := strings.Index(m.text[from:to], " #"); i >= 0 {
			to = from + i
		}
		if flow {
			if i := strings.IndexAny(m.text[from:to], ",}]"); i >= 0 {
				to = from + i
			}
		}
		to = from + len(strings.TrimRight(m.text[from:to], " \t\r"))
	}
	if to <= from {
		return secretSpan{}, errMaskUnsupported
	}
	var got yaml.Node
	raw := m.text[from:to]
	if n.Style&(yaml.LiteralStyle|yaml.FoldedStyle) != 0 {
		raw = "v: " + raw
	}
	if err := yaml.Unmarshal([]byte(raw), &got); err != nil || len(got.Content) != 1 {
		return secretSpan{}, errMaskUnsupported
	}
	value := got.Content[0]
	if n.Style&(yaml.LiteralStyle|yaml.FoldedStyle) == 0 && (value.Kind != yaml.ScalarNode || value.Value != n.Value) {
		return secretSpan{}, errMaskUnsupported
	}
	return secretSpan{from, to}, nil
}
