package config

import "gopkg.in/yaml.v3"

// Small helpers over yaml.Node mappings. The upgrader works on nodes rather than maps so comments and key
// order survive the rewrite.

func newYamlMap() *yaml.Node { return &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"} }

func newYamlStr(v string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: v}
}

func newYamlFlowSeq(items []string) *yaml.Node {
	n := &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq", Style: yaml.FlowStyle}
	for _, it := range items {
		n.Content = append(n.Content, newYamlStr(it))
	}
	return n
}

func isYamlMap(n *yaml.Node) bool { return n != nil && n.Kind == yaml.MappingNode }

// yamlIndex returns the position of the key node in the mapping, or -1.
func yamlIndex(m *yaml.Node, key string) int {
	if !isYamlMap(m) {
		return -1
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return i
		}
	}
	return -1
}

func yamlGet(m *yaml.Node, key string) *yaml.Node {
	if i := yamlIndex(m, key); i >= 0 {
		return m.Content[i+1]
	}
	return nil
}

// yamlRemove deletes the key and returns the removed (key, value) nodes.
func yamlRemove(m *yaml.Node, key string) (k, v *yaml.Node) {
	i := yamlIndex(m, key)
	if i < 0 {
		return nil, nil
	}
	k, v = m.Content[i], m.Content[i+1]
	m.Content = append(m.Content[:i], m.Content[i+2:]...)
	return k, v
}

// yamlInsertAt inserts a pair at the key-node position pos (appends when out of range).
func yamlInsertAt(m *yaml.Node, pos int, k, v *yaml.Node) {
	if pos < 0 || pos > len(m.Content) {
		pos = len(m.Content)
	}
	m.Content = append(m.Content, nil, nil)
	copy(m.Content[pos+2:], m.Content[pos:])
	m.Content[pos], m.Content[pos+1] = k, v
}

func yamlPut(m *yaml.Node, key string, v *yaml.Node) {
	if i := yamlIndex(m, key); i >= 0 {
		m.Content[i+1] = v
		return
	}
	m.Content = append(m.Content, newYamlStr(key), v)
}

func yamlKeys(m *yaml.Node) []string {
	var out []string
	for i := 0; isYamlMap(m) && i+1 < len(m.Content); i += 2 {
		out = append(out, m.Content[i].Value)
	}
	return out
}

func yamlScalar(n *yaml.Node) (string, bool) {
	if n == nil || n.Kind != yaml.ScalarNode {
		return "", false
	}
	return n.Value, true
}

// yamlStringList reads a scalar or a sequence of scalars; ok is false when an element is not a scalar.
func yamlStringList(n *yaml.Node) ([]string, bool) {
	if n == nil {
		return nil, true
	}
	switch n.Kind {
	case yaml.ScalarNode:
		if n.Value == "" {
			return nil, true
		}
		return []string{n.Value}, true
	case yaml.SequenceNode:
		var out []string
		for _, c := range n.Content {
			if c.Kind != yaml.ScalarNode {
				return nil, false
			}
			if c.Value != "" {
				out = append(out, c.Value)
			}
		}
		return out, true
	}
	return nil, false
}

// yamlCarryComments moves the comments of an old key onto its replacement.
func yamlCarryComments(from, to *yaml.Node) {
	if from == nil || to == nil {
		return
	}
	if from.HeadComment != "" {
		if to.HeadComment != "" {
			to.HeadComment += "\n"
		}
		to.HeadComment += from.HeadComment
	}
	if from.LineComment != "" && to.LineComment == "" {
		to.LineComment = from.LineComment
	}
	if from.FootComment != "" {
		if to.FootComment != "" {
			to.FootComment += "\n"
		}
		to.FootComment += from.FootComment
	}
}
