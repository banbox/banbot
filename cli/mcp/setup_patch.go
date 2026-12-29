package mcp

// Minimal edits of config.local.yml: the YAML node tree keeps the comments, and a file without the edited
// section only gets a block appended.

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// configChange sets one key to a value.
type configChange struct {
	path  []string
	value *yaml.Node
}

func yamlNode(v any) (*yaml.Node, error) {
	var n yaml.Node
	if err := n.Encode(v); err != nil {
		return nil, err
	}
	return &n, nil
}

func parseDocument(raw []byte) (*yaml.Node, error) {
	var doc yaml.Node
	if err := yaml.NewDecoder(bytes.NewReader(raw)).Decode(&doc); err != nil && err != io.EOF {
		return nil, err
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 {
		return &yaml.Node{Kind: yaml.DocumentNode}, nil
	}
	return &doc, nil
}

func mappingValue(n *yaml.Node, key string) *yaml.Node {
	if n == nil || n.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return n.Content[i+1]
		}
	}
	return nil
}

// layeredNode is the value the last layer that writes path gives it, nil when none does.
func layeredNode(layers []*yaml.Node, path ...string) *yaml.Node {
	var found *yaml.Node
	for _, doc := range layers {
		if len(doc.Content) == 0 {
			continue
		}
		n := doc.Content[0]
		for _, key := range path {
			n = mappingValue(n, key)
		}
		if n != nil {
			found = n
		}
	}
	return found
}

func setPath(root *yaml.Node, path []string, value *yaml.Node) {
	for i, key := range path {
		child := mappingValue(root, key)
		if i == len(path)-1 {
			if child == nil {
				root.Content = append(root.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: key}, value)
				return
			}
			head, line, foot := child.HeadComment, child.LineComment, child.FootComment
			*child = *value
			child.HeadComment, child.LineComment, child.FootComment = head, line, foot
			return
		}
		if child == nil {
			child = &yaml.Node{Kind: yaml.MappingNode}
			root.Content = append(root.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: key}, child)
		} else if child.Kind != yaml.MappingNode {
			*child = yaml.Node{Kind: yaml.MappingNode}
		}
		child.Style = 0
		root = child
	}
}

func encodeYAML(n *yaml.Node) ([]byte, error) {
	var b bytes.Buffer
	enc := yaml.NewEncoder(&b)
	enc.SetIndent(2)
	if err := enc.Encode(n); err != nil {
		return nil, err
	}
	return b.Bytes(), enc.Close()
}

const setupMarker = "# added by `bot mcp setup`"

// patchConfig applies changes to the text of config.local.yml.
func patchConfig(local []byte, changes []configChange) ([]byte, error) {
	if len(changes) == 0 {
		return local, nil
	}
	doc, err := parseDocument(local)
	if err != nil {
		return nil, fmt.Errorf("config.local.yml: %w", err)
	}
	var root *yaml.Node
	if len(doc.Content) > 0 {
		root = doc.Content[0]
		if root.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("config.local.yml is not a mapping")
		}
	}
	appendOnly := !slices.ContainsFunc(changes, func(c configChange) bool { return mappingValue(root, c.path[0]) != nil }) &&
		(root == nil || root.Style&yaml.FlowStyle == 0)
	if !appendOnly {
		for _, c := range changes {
			setPath(root, c.path, c.value)
		}
		return encodeYAML(doc)
	}
	block := &yaml.Node{Kind: yaml.MappingNode}
	for _, c := range changes {
		setPath(block, c.path, c.value)
	}
	text, err := encodeYAML(block)
	if err != nil {
		return nil, err
	}
	out := slices.Clone(local)
	if len(out) > 0 && !bytes.HasSuffix(out, []byte("\n")) {
		out = append(out, '\n')
	}
	return append(append(out, setupMarker+"\n"...), text...), nil
}

var secretLine = regexp.MustCompile(`(?i)(\b(?:pwd|pwd_hash|jwt_secret_key|password|secret|secret_key|api_key|api_secret|token|corp_secret|url)\s*:[ \t]*)("[^"]*"|'[^']*'|[^\s,}#][^,}#]*)`)

// redactConfigLine hides literal secrets; a ${VAR} reference names no value and stays.
func redactConfigLine(line string) string {
	return secretLine.ReplaceAllStringFunc(line, func(m string) string {
		parts := secretLine.FindStringSubmatch(m)
		if strings.HasPrefix(strings.Trim(parts[2], `"'`), "${") {
			return m
		}
		return parts[1] + "<redacted>"
	})
}

// configDiff lists the changed lines of before and after with two lines of context, secrets redacted.
func configDiff(before, after []byte) string {
	a, b := splitLines(before), splitLines(after)
	// longest common subsequence: configuration files are small
	lcs := make([][]int, len(a)+1)
	for i := range lcs {
		lcs[i] = make([]int, len(b)+1)
	}
	for i := len(a) - 1; i >= 0; i-- {
		for j := len(b) - 1; j >= 0; j-- {
			if a[i] == b[j] {
				lcs[i][j] = lcs[i+1][j+1] + 1
			} else {
				lcs[i][j] = max(lcs[i+1][j], lcs[i][j+1])
			}
		}
	}
	var lines []string
	var changed []int
	for i, j := 0, 0; i < len(a) || j < len(b); {
		switch {
		case i < len(a) && j < len(b) && a[i] == b[j]:
			lines = append(lines, "  "+a[i])
			i, j = i+1, j+1
		case j < len(b) && (i == len(a) || lcs[i][j+1] >= lcs[i+1][j]):
			changed = append(changed, len(lines))
			lines = append(lines, "+ "+b[j])
			j++
		default:
			changed = append(changed, len(lines))
			lines = append(lines, "- "+a[i])
			i++
		}
	}
	var out strings.Builder
	last := -1
	for _, c := range changed {
		for k := max(c-2, last+1); k <= min(c+2, len(lines)-1); k++ {
			if k > last+1 {
				out.WriteString("  ...\n")
			}
			out.WriteString(redactConfigLine(lines[k]) + "\n")
			last = k
		}
	}
	return out.String()
}

func splitLines(b []byte) []string {
	if len(b) == 0 {
		return nil
	}
	return strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
}

// writeBackup keeps the original of path before it is replaced.
func writeBackup(path string, data []byte, stamp string) (string, error) {
	for i := 0; i < 100; i++ {
		name := path + ".bak-" + stamp
		if i > 0 {
			name = fmt.Sprintf("%s-%d", name, i)
		}
		f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if os.IsExist(err) {
			continue
		}
		if err != nil {
			return "", err
		}
		_, err = f.Write(data)
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
		return name, err
	}
	return "", fmt.Errorf("cannot create a backup of %s", path)
}
