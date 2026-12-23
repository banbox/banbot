package setup

import (
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/banbox/banbot/config"
	"gopkg.in/yaml.v3"
)

const Mask = "••••••••"
const FileLimit = 1 << 20

var EnvRef = regexp.MustCompile(`^\$(?:[A-Za-z_][A-Za-z0-9_]*|\{[A-Za-z_][A-Za-z0-9_]*\})$`)

// ErrChanged reports that the file changed since it was read.
var ErrChanged = errors.New("Configuration changed. Reload it before saving.")
var ErrInvalidYAML = errors.New("Invalid configuration YAML")

func ReadFile(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if info, err := file.Stat(); err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("Configuration must be a regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(file, FileLimit+1))
	if len(raw) > FileLimit {
		return nil, errors.New("Configuration exceeds the editor size limit")
	}
	return raw, err
}

func ParseYAML(raw []byte) (*yaml.Node, error) {
	root := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	var doc yaml.Node
	decoder := yaml.NewDecoder(strings.NewReader(string(raw)))
	if err := decoder.Decode(&doc); err == io.EOF {
		return root, nil
	} else if err != nil || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, ErrInvalidYAML
	}
	if err := decoder.Decode(&yaml.Node{}); err != io.EOF {
		return nil, ErrInvalidYAML
	}
	root = doc.Content[0]
	if err := ValidateNodes(root, 0); err != nil {
		return nil, err
	}
	return root, nil
}

func ValidateNodes(node *yaml.Node, depth int) error {
	if depth > 64 {
		return ErrInvalidYAML
	}
	if node.Kind == yaml.MappingNode {
		keys := map[string]bool{}
		for i := 0; i < len(node.Content); i += 2 {
			key := node.Content[i]
			if key.Kind != yaml.ScalarNode || keys[key.Value] {
				return ErrInvalidYAML
			}
			keys[key.Value] = true
		}
	}
	for _, child := range node.Content {
		if err := ValidateNodes(child, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func Child(node *yaml.Node, key string) *yaml.Node {
	if node == nil || node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return node.Content[i+1]
		}
	}
	return nil
}

func Lookup(node *yaml.Node, path []string) *yaml.Node {
	for _, key := range path {
		if node != nil && node.Kind == yaml.AliasNode {
			node = node.Alias
		}
		node = Child(node, key)
	}
	return node
}

func SetValue(root *yaml.Node, path []string, value any) error {
	for i, key := range path {
		if root.Kind != yaml.MappingNode || root.Anchor != "" || Child(root, "<<") != nil {
			return ErrInvalidYAML
		}
		child := Child(root, key)
		if child == nil {
			child = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			root.Content = append(root.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, child)
		}
		if i == len(path)-1 {
			if child.Kind == yaml.AliasNode || child.Anchor != "" {
				return ErrInvalidYAML
			}
			node := &yaml.Node{}
			if err := node.Encode(value); err != nil {
				return ErrInvalidYAML
			}
			node.HeadComment, node.LineComment, node.FootComment = child.HeadComment, child.LineComment, child.FootComment
			*child = *node
		}
		root = child
	}
	return nil
}

func SensitiveKey(key string) bool {
	key = strings.NewReplacer("_", "", "-", "", ".", "").Replace(strings.ToLower(key))
	return strings.Contains(key, "secret") || strings.Contains(key, "token") ||
		strings.Contains(key, "password") || strings.Contains(key, "credential") || strings.Contains(key, "apikey") ||
		strings.HasSuffix(key, "privatekey") || strings.HasSuffix(key, "passphrase") ||
		key == "pwd" || key == "pwdhash" || key == "authorization" || key == "cookie" || key == "accesskey"
}

// CredentialExtra reports a value under accounts.<name>.(prod|test).extra: venue-specific account options,
// secret whatever their key.
func CredentialExtra(path string) bool {
	parts := strings.Split(path, "/")
	return len(parts) == 6 && parts[1] == "accounts" && (parts[3] == "prod" || parts[3] == "test") && parts[4] == "extra"
}

func SecretValue(value string) string {
	if value == "" || EnvRef.MatchString(value) {
		return value
	}
	return Mask
}

func SensitiveValue(value string) bool {
	if u, err := url.Parse(value); err == nil && u.Host != "" {
		if u.User != nil {
			return true
		}
		for key := range u.Query() {
			if SensitiveKey(key) {
				return true
			}
		}
	}
	return false
}

// The editable projection omits comments, which may contain copied credentials.
// Anchors/merges can expose the same value at several addresses. Keep those
// documents on disk unchanged and use the form for unrelated scalar changes.
func ProjectYAML(node *yaml.Node, parent string) error {
	if node.Anchor != "" || node.Kind == yaml.AliasNode {
		return ErrInvalidYAML
	}
	node.HeadComment, node.LineComment, node.FootComment = "", "", ""
	if node.Tag == "!!merge" {
		return ErrInvalidYAML
	}
	if parent == "/database/url" || parent == "/database/sid_registry_url" || SensitiveKey(filepath.Base(parent)) || CredentialExtra(parent) {
		value := Mask
		if node.Kind == yaml.ScalarNode {
			value = SecretValue(node.Value)
		}
		*node = yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}
		return nil
	}
	if node.Kind == yaml.ScalarNode && (SensitiveValue(node.Value) ||
		config.SecretScalar(strings.Split(strings.TrimPrefix(parent, "/"), "/"), node.Value)) {
		node.Value, node.Tag, node.Style = Mask, "!!str", 0
	}
	if node.Kind == yaml.MappingNode {
		for i := 0; i < len(node.Content); i += 2 {
			key := node.Content[i]
			key.HeadComment, key.LineComment, key.FootComment = "", "", ""
			if key.Tag == "!!merge" || key.Anchor != "" || SensitiveValue(key.Value) {
				return ErrInvalidYAML
			}
			if err := ProjectYAML(node.Content[i+1], parent+"/"+key.Value); err != nil {
				return err
			}
		}
	} else {
		for _, child := range node.Content {
			if err := ProjectYAML(child, parent+"/[]"); err != nil {
				return err
			}
		}
	}
	return nil
}

// Restore each token from the same key or sequence position in the original.
// Compare the projected nodes so that moving a token cannot retrieve another
// value from a field that was shown in clear text.
func RestoreYAML(candidate, original, projected *yaml.Node) error {
	if candidate == nil {
		return nil
	}
	if candidate.Kind == yaml.ScalarNode && candidate.Value == Mask {
		if original == nil || projected == nil || projected.Kind != yaml.ScalarNode || projected.Value != Mask {
			return ErrInvalidYAML
		}
		*candidate = *original
		return nil
	}
	if candidate.Kind == yaml.MappingNode {
		for i := 0; i < len(candidate.Content); i += 2 {
			key := candidate.Content[i].Value
			if err := RestoreYAML(candidate.Content[i+1], Child(original, key), Child(projected, key)); err != nil {
				return err
			}
		}
	} else if candidate.Kind == yaml.SequenceNode {
		for i, node := range candidate.Content {
			var before, masked *yaml.Node
			if original != nil && original.Kind == yaml.SequenceNode && i < len(original.Content) {
				before = original.Content[i]
			}
			if projected != nil && projected.Kind == yaml.SequenceNode && i < len(projected.Content) {
				masked = projected.Content[i]
			}
			if err := RestoreYAML(node, before, masked); err != nil {
				return err
			}
		}
	}
	return nil
}

func SaveFile(path string, raw, candidate []byte) error {
	if err := config.WriteConfigAtomic(path, raw, candidate); err != nil {
		if strings.Contains(err.Error(), "conflict") {
			return ErrChanged
		}
		return errors.New("Unable to save configuration")
	}
	return nil
}
