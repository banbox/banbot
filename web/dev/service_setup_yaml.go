package dev

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/banbox/banbot/config"
	"gopkg.in/yaml.v3"
)

const setupMask = "••••••••"
const setupFileLimit = 1 << 20

var setupDigestKey = func() [32]byte {
	var key [32]byte
	rand.Read(key[:])
	return key
}()

var setupEnvRef = regexp.MustCompile(`^\$(?:[A-Za-z_][A-Za-z0-9_]*|\{[A-Za-z_][A-Za-z0-9_]*\})$`)
var errSetupYAML = errors.New("Invalid configuration YAML")

func setupDigest(parts ...[]byte) string {
	hash := hmac.New(sha256.New, setupDigestKey[:])
	for _, part := range parts {
		fmt.Fprintf(hash, "%d:", len(part))
		hash.Write(part)
	}
	return hex.EncodeToString(hash.Sum(nil))
}

// Setup endpoints only read or update regular configuration files under the
// configured data directory. A symlink can change the writer's target.
func (s *DevServer) setupPath(file string) (string, error) {
	dir := s.DataDir()
	if dir == "" {
		return "", errors.New("Data directory is unavailable")
	}
	var name string
	switch file {
	case "base":
		name = "config.yml"
	case "local":
		name = "config.local.yml"
	default:
		return "", errors.New("Unknown configuration file")
	}
	path := filepath.Join(dir, name)
	info, err := os.Lstat(path)
	if err != nil && !os.IsNotExist(err) || err == nil && !info.Mode().IsRegular() {
		return "", errors.New("Configuration file must be a regular file in the data directory")
	}
	return path, nil
}

func readSetupFile(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if info, err := file.Stat(); err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("Configuration must be a regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(file, setupFileLimit+1))
	if len(raw) > setupFileLimit {
		return nil, errors.New("Configuration exceeds the editor size limit")
	}
	return raw, err
}

func setupYAML(raw []byte) (*yaml.Node, error) {
	root := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	var doc yaml.Node
	decoder := yaml.NewDecoder(strings.NewReader(string(raw)))
	if err := decoder.Decode(&doc); err == io.EOF {
		return root, nil
	} else if err != nil || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, errSetupYAML
	}
	if err := decoder.Decode(&yaml.Node{}); err != io.EOF {
		return nil, errSetupYAML
	}
	root = doc.Content[0]
	if err := validateSetupNodes(root, 0); err != nil {
		return nil, err
	}
	return root, nil
}

func validateSetupNodes(node *yaml.Node, depth int) error {
	if depth > 64 {
		return errSetupYAML
	}
	if node.Kind == yaml.MappingNode {
		keys := map[string]bool{}
		for i := 0; i < len(node.Content); i += 2 {
			key := node.Content[i]
			if key.Kind != yaml.ScalarNode || keys[key.Value] {
				return errSetupYAML
			}
			keys[key.Value] = true
		}
	}
	for _, child := range node.Content {
		if err := validateSetupNodes(child, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func setupChild(node *yaml.Node, key string) *yaml.Node {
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

func setupLookup(node *yaml.Node, path []string) *yaml.Node {
	for _, key := range path {
		if node != nil && node.Kind == yaml.AliasNode {
			node = node.Alias
		}
		node = setupChild(node, key)
	}
	return node
}

func setSetupValue(root *yaml.Node, path []string, value any) error {
	for i, key := range path {
		if root.Kind != yaml.MappingNode || root.Anchor != "" || setupChild(root, "<<") != nil {
			return errSetupYAML
		}
		child := setupChild(root, key)
		if child == nil {
			child = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			root.Content = append(root.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, child)
		}
		if i == len(path)-1 {
			if child.Kind == yaml.AliasNode || child.Anchor != "" {
				return errSetupYAML
			}
			node := &yaml.Node{}
			if err := node.Encode(value); err != nil {
				return errSetupYAML
			}
			node.HeadComment, node.LineComment, node.FootComment = child.HeadComment, child.LineComment, child.FootComment
			*child = *node
		}
		root = child
	}
	return nil
}

func setupSensitiveKey(key string) bool {
	key = strings.NewReplacer("_", "", "-", "", ".", "").Replace(strings.ToLower(key))
	return strings.Contains(key, "secret") || strings.Contains(key, "token") ||
		strings.Contains(key, "password") || strings.Contains(key, "credential") || strings.Contains(key, "apikey") ||
		strings.HasSuffix(key, "privatekey") || strings.HasSuffix(key, "passphrase") ||
		key == "pwd" || key == "pwdhash" || key == "authorization" || key == "cookie" || key == "accesskey"
}

// setupCredentialExtra reports a value under accounts.<name>.(prod|test).extra: venue-specific account options,
// secret whatever their key.
func setupCredentialExtra(path string) bool {
	parts := strings.Split(path, "/")
	return len(parts) == 6 && parts[1] == "accounts" && (parts[3] == "prod" || parts[3] == "test") && parts[4] == "extra"
}

func setupSecretValue(value string) string {
	if value == "" || setupEnvRef.MatchString(value) {
		return value
	}
	return setupMask
}

func setupSensitiveValue(value string) bool {
	if u, err := url.Parse(value); err == nil && u.Host != "" {
		if u.User != nil {
			return true
		}
		for key := range u.Query() {
			if setupSensitiveKey(key) {
				return true
			}
		}
	}
	return false
}

// The editable projection omits comments, which may contain copied credentials.
// Anchors/merges can expose the same value at several addresses. Keep those
// documents on disk unchanged and use the form for unrelated scalar changes.
func projectSetupYAML(node *yaml.Node, parent string) error {
	if node.Anchor != "" || node.Kind == yaml.AliasNode {
		return errSetupYAML
	}
	node.HeadComment, node.LineComment, node.FootComment = "", "", ""
	if node.Tag == "!!merge" {
		return errSetupYAML
	}
	if parent == "/database/url" || parent == "/database/sid_registry_url" || setupSensitiveKey(filepath.Base(parent)) || setupCredentialExtra(parent) {
		value := setupMask
		if node.Kind == yaml.ScalarNode {
			value = setupSecretValue(node.Value)
		}
		*node = yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}
		return nil
	}
	if node.Kind == yaml.ScalarNode && setupSensitiveValue(node.Value) {
		node.Value, node.Tag, node.Style = setupMask, "!!str", 0
	}
	if node.Kind == yaml.MappingNode {
		for i := 0; i < len(node.Content); i += 2 {
			key := node.Content[i]
			key.HeadComment, key.LineComment, key.FootComment = "", "", ""
			if key.Tag == "!!merge" || key.Anchor != "" || setupSensitiveValue(key.Value) {
				return errSetupYAML
			}
			if err := projectSetupYAML(node.Content[i+1], parent+"/"+key.Value); err != nil {
				return err
			}
		}
	} else {
		for _, child := range node.Content {
			if err := projectSetupYAML(child, parent+"/[]"); err != nil {
				return err
			}
		}
	}
	return nil
}

// Restore each token from the same key or sequence position in the original.
// Compare the projected nodes so that moving a token cannot retrieve another
// value from a field that was shown in clear text.
func restoreSetupYAML(candidate, original, projected *yaml.Node) error {
	if candidate == nil {
		return nil
	}
	if candidate.Kind == yaml.ScalarNode && candidate.Value == setupMask {
		if original == nil || projected == nil || projected.Kind != yaml.ScalarNode || projected.Value != setupMask {
			return errSetupYAML
		}
		*candidate = *original
		return nil
	}
	if candidate.Kind == yaml.MappingNode {
		for i := 0; i < len(candidate.Content); i += 2 {
			key := candidate.Content[i].Value
			if err := restoreSetupYAML(candidate.Content[i+1], setupChild(original, key), setupChild(projected, key)); err != nil {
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
			if err := restoreSetupYAML(node, before, masked); err != nil {
				return err
			}
		}
	}
	return nil
}

func saveSetupFile(path string, raw, candidate []byte) error {
	if err := config.WriteConfigAtomic(path, raw, candidate); err != nil {
		if strings.Contains(err.Error(), "conflict") {
			return &editorError{status: 409, message: "Configuration changed. Reload it before saving."}
		}
		return errors.New("Unable to save configuration")
	}
	return nil
}
