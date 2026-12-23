package config

import (
	"bytes"
	"errors"
	"strings"

	"gopkg.in/yaml.v3"
)

// SnapshotText is the form in which a configuration document may be stored (a result directory, a task row): every
// credential RedactConfigText finds is removed with its key, so that loading it again takes the value from the local
// configuration (RestoreSecrets) instead of a placeholder. A document that holds no unmasked credential is returned
// unchanged (changed is false), which makes repeating it harmless.
func SnapshotText(data []byte) (out []byte, changed bool, err error) {
	redacted := RedactConfigText(string(data))
	if strings.Count(redacted, redactedValue) <= strings.Count(string(data), redactedValue) {
		return data, false, nil
	}
	out, err = withoutRedacted([]byte(redacted))
	return out, err == nil, err
}

func withoutRedacted(data []byte) ([]byte, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	dropRedacted(&doc)
	return encodeYAML(&doc)
}

func encodeYAML(doc *yaml.Node) ([]byte, error) {
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := errors.Join(enc.Encode(doc), enc.Close()); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// RestoreSecrets adds to snapshot the credentials that source (the local configuration) holds and snapshot lacks.
// Only a key missing inside a mapping the snapshot has is added: a snapshot gains no account or section it did not
// name, and a value it states is never replaced. Without anything to add the snapshot is returned unchanged.
func RestoreSecrets(snapshot, source []byte) ([]byte, error) {
	var dst, src yaml.Node
	if err := yaml.Unmarshal(snapshot, &dst); err != nil {
		return nil, err
	}
	if err := yaml.Unmarshal(source, &src); err != nil {
		return nil, err
	}
	if len(dst.Content) == 0 || len(src.Content) == 0 || !restoreNode(dst.Content[0], src.Content[0], nil) {
		return snapshot, nil
	}
	return encodeYAML(&dst)
}

func restoreNode(dst, src *yaml.Node, path []string) (added bool) {
	if dst.Kind == yaml.SequenceNode && src.Kind == yaml.SequenceNode && len(dst.Content) == len(src.Content) {
		for i := range dst.Content {
			added = restoreNode(dst.Content[i], src.Content[i], path) || added
		}
		return added
	}
	if dst.Kind != yaml.MappingNode || src.Kind != yaml.MappingNode {
		return false
	}
	present := make(map[string]*yaml.Node, len(dst.Content)/2)
	for i := 0; i+1 < len(dst.Content); i += 2 {
		present[dst.Content[i].Value] = dst.Content[i+1]
	}
	for i := 0; i+1 < len(src.Content); i += 2 {
		key, value := src.Content[i], src.Content[i+1]
		child := append(path[:len(path):len(path)], key.Value)
		if current, ok := present[key.Value]; ok {
			added = restoreNode(current, value, child) || added
		} else if len(path) > 0 && (underSecret(child) || value.Kind == yaml.ScalarNode && embedsCredential(value.Value)) {
			dst.Content = append(dst.Content, key, value)
			added = true
		}
	}
	return added
}

// underSecret reports whether a key of path, or a block containing it, is one the redaction rules mask.
func underSecret(path []string) bool {
	for i, key := range path {
		if secretChild(path[:i], key) {
			return true
		}
	}
	return false
}
