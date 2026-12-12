package research

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/web/workspace/fail"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"io"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
	"gopkg.in/yaml.v3"
)

// ParamsArgs edits the factor strategy parameters of inline backtest YAML files. Paths are the editor
// documents in overlay order (all configs, sorted, when empty).
type ParamsArgs struct {
	Configs    map[string]string          `json:"configs" validate:"required"`
	Paths      []string                   `json:"paths,omitempty"`
	Definition string                     `json:"definition,omitempty"`
	Index      *int                       `json:"index,omitempty"`
	Changes    map[string]json.RawMessage `json:"changes,omitempty"`
}

// ParamsPolicy is one factor policy with its definition metadata and current values.
type ParamsPolicy struct {
	Index      int                       `json:"index"`
	Name       string                    `json:"name"`
	Definition runner.DefinitionMetadata `json:"definition"`
	Values     map[string]any            `json:"values"`
}

// ParamsResult is the edited YAML and the factor policies of the edited document.
type ParamsResult struct {
	Path     string         `json:"path"`
	Config   string         `json:"config,omitempty"`
	Policies []ParamsPolicy `json:"policies"`
}

// The CLI replaces run_policy as a whole on overlay. Find the last editor
// document defining it and keep the change in that document.
func factorDraftDocument(args *ParamsArgs) (string, *yaml.Node, error) {
	paths := args.Paths
	if len(paths) == 0 {
		paths = slices.Sorted(maps.Keys(args.Configs))
	}
	var fallback *yaml.Node
	var fallbackPath string
	for i := len(paths) - 1; i >= 0; i-- {
		path := paths[i]
		raw, ok := args.Configs[path]
		if !ok {
			return "", nil, fmt.Errorf("missing editor configuration %q", path)
		}
		if strings.TrimSpace(raw) == "" {
			continue
		}
		doc := new(yaml.Node)
		yamlIn := yaml.NewDecoder(strings.NewReader(raw))
		if err := yamlIn.Decode(doc); err != nil {
			return "", nil, err
		}
		if err := yamlIn.Decode(new(yaml.Node)); err != io.EOF {
			return "", nil, fmt.Errorf("expected one YAML document in %s", path)
		}
		var fields map[string]any
		if err := doc.Decode(&fields); err != nil {
			return "", nil, err
		}
		if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
			continue
		}
		if _, hasPolicies := fields["run_policy"]; hasPolicies {
			return path, doc, nil
		}
		if fallback == nil {
			fallbackPath, fallback = path, doc
		}
	}
	if fallback == nil {
		return "", nil, fmt.Errorf("a YAML configuration is required")
	}
	return fallbackPath, fallback, nil
}

func draftKey(mapping *yaml.Node, key string) *yaml.Node {
	if mapping != nil && mapping.Kind == yaml.MappingNode {
		for i := 0; i < len(mapping.Content); i += 2 {
			if mapping.Content[i].Value == key {
				return mapping.Content[i+1]
			}
		}
	}
	return nil
}

func draftText(mapping *yaml.Node, key string) string {
	if node := draftKey(mapping, key); node != nil && node.ShortTag() == "!!str" {
		return node.Value
	}
	return ""
}

func draftEditable(mapping *yaml.Node) bool {
	return mapping.Kind == yaml.MappingNode && mapping.Anchor == "" && draftKey(mapping, "<<") == nil
}

func setDraftKey(mapping *yaml.Node, key string, value *yaml.Node) error {
	if !draftEditable(mapping) {
		return fmt.Errorf("edit YAML directly when %q uses aliases, anchors or merges", key)
	}
	for i := 0; i < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value != key {
			continue
		}
		node := mapping.Content[i+1]
		if node.Kind != yaml.ScalarNode || node.Anchor != "" {
			return fmt.Errorf("edit YAML directly for %q", key)
		}
		if value == nil {
			mapping.Content = slices.Delete(mapping.Content, i, i+2)
			return nil
		}
		value.HeadComment, value.LineComment, value.FootComment = node.HeadComment, node.LineComment, node.FootComment
		*node = *value
		return nil
	}
	if value != nil {
		mapping.Content = append(mapping.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, value)
	}
	return nil
}

// EditParams changes the parameters of a factor strategy in the inline backtest YAML and returns the
// updated YAML. It only returns text and never saves.
func EditParams(args *ParamsArgs) (*ParamsResult, error) {
	path, doc, err := factorDraftDocument(args)
	if err != nil {
		return nil, err
	}
	root := doc.Content[0]
	list := draftKey(root, "run_policy")
	if !draftEditable(root) || list != nil && (list.Anchor != "" || list.Kind != yaml.SequenceNode && list.ShortTag() != "!!null") {
		return nil, fmt.Errorf("a direct run_policy sequence is required for form editing")
	}
	result := &ParamsResult{Path: path, Policies: []ParamsPolicy{}}
	switch {
	case args.Definition != "":
		if args.Index != nil || len(args.Changes) > 0 {
			return nil, fmt.Errorf("add a definition or edit one policy at a time")
		}
		metadata, ok := runner.DescribeDefinition(args.Definition)
		if !ok {
			return nil, fmt.Errorf("unknown factor definition %q", args.Definition)
		}
		policy := new(yaml.Node)
		if err := policy.Encode(map[string]string{"name": metadata.Name, "engine": config.EngineFactor}); err != nil {
			return nil, err
		}
		if list == nil || list.ShortTag() == "!!null" {
			if err := setDraftKey(root, "run_policy", &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}); err != nil {
				return nil, err
			}
			list = draftKey(root, "run_policy")
		}
		list.Content = append(list.Content, policy)
	case args.Index != nil:
		if list == nil || *args.Index < 0 || *args.Index >= len(list.Content) {
			return nil, fmt.Errorf("unknown run_policy index")
		}
		policy := list.Content[*args.Index]
		metadata, ok := factorDraftDefinition(policy)
		if !ok || !draftEditable(policy) {
			return nil, fmt.Errorf("run_policy[%d] has no editable factor definition", *args.Index)
		}
		if err := applyFactorDraftChanges(policy, metadata, args.Changes); err != nil {
			return nil, err
		}
	case len(args.Changes) > 0:
		return nil, fmt.Errorf("run_policy index is required to edit parameters")
	}
	if args.Definition != "" || len(args.Changes) > 0 {
		var output bytes.Buffer
		encoder := yaml.NewEncoder(&output)
		encoder.SetIndent(2)
		if err := encoder.Encode(doc); err != nil {
			return nil, err
		}
		result.Config = output.String()
	}
	if list != nil {
		for i, policy := range list.Content {
			if metadata, ok := factorDraftDefinition(policy); ok && draftEditable(policy) {
				result.Policies = append(result.Policies, readFactorDraftPolicy(i, policy, metadata))
			}
		}
	}
	return result, nil
}

func factorDraftSection(policy *yaml.Node, key string) (*yaml.Node, *yaml.Node) {
	if node := draftKey(policy, key); node != nil {
		return policy, node
	}
	if legacy := draftKey(policy, "factor"); legacy != nil {
		if node := draftKey(legacy, key); node != nil {
			return legacy, node
		}
	}
	return policy, nil
}

func factorDraftDefinition(policy *yaml.Node) (runner.DefinitionMetadata, bool) {
	legacy := draftKey(policy, "factor")
	if draftText(policy, "engine") != config.EngineFactor || legacy != nil && !draftEditable(legacy) {
		return runner.DefinitionMetadata{}, false
	}
	if _, expr := factorDraftSection(policy, "expressions"); expr != nil {
		return runner.DefinitionMetadata{}, false
	}
	if _, explicit := factorDraftSection(policy, "definition"); explicit != nil && explicit.ShortTag() == "!!str" {
		metadata, found := runner.DescribeDefinition(explicit.Value)
		return metadata, found && metadata.Name == explicit.Value
	}
	name := draftText(policy, "name")
	if name == "MomentumVol" {
		name = "momentum-vol"
	}
	metadata, found := runner.DescribeDefinition(name)
	return metadata, found && metadata.Name == name
}

func draftParameterNode(policy *yaml.Node, path string) *yaml.Node {
	section, rest := policy, path
	for key, remaining, nested := strings.Cut(rest, "."); nested; key, remaining, nested = strings.Cut(rest, ".") {
		if section == policy {
			_, section = factorDraftSection(policy, key)
		} else {
			section = draftKey(section, key)
		}
		rest = remaining
	}
	return draftKey(section, rest)
}

func readFactorDraftPolicy(index int, policy *yaml.Node, metadata runner.DefinitionMetadata) ParamsPolicy {
	item := ParamsPolicy{Index: index, Name: draftText(policy, "name"), Definition: metadata, Values: map[string]any{}}
	for _, param := range metadata.Parameters {
		path := param.Path
		node := draftParameterNode(policy, path)
		if node == nil && param.FallbackPath != "" {
			path = param.FallbackPath
			node = draftParameterNode(policy, path)
		}
		if node == nil {
			if param.Default != nil {
				item.Values[param.Name] = param.Default
			}
			continue
		}
		var value any
		if err := node.Decode(&value); err != nil {
			continue
		}
		switch typed := value.(type) {
		case float64:
			if math.IsNaN(typed) || math.IsInf(typed, 0) {
				continue
			}
		case bool, string, int, int64, uint64:
		default:
			continue
		}
		if param.Type == "boolean" && strings.HasPrefix(path, "params.") {
			switch value {
			case 0, 0.0:
				value = false
			case 1, 1.0:
				value = true
			}
		}
		item.Values[param.Name] = value
	}
	return item
}

func applyFactorDraftChanges(policy *yaml.Node, metadata runner.DefinitionMetadata, changes map[string]json.RawMessage) error {
	matched := 0
	for _, param := range metadata.Parameters {
		raw, changed := changes[param.Name]
		if !changed {
			continue
		}
		matched++
		path := param.Path
		if draftParameterNode(policy, path) == nil && param.FallbackPath != "" && draftParameterNode(policy, param.FallbackPath) != nil {
			path = param.FallbackPath
		}
		value, err := factorDraftValue(param, path, raw)
		if err != nil {
			return err
		}
		if err := writeFactorDraftParameter(policy, path, value); err != nil {
			return err
		}
	}
	if matched != len(changes) {
		return fmt.Errorf("change includes an undeclared parameter")
	}
	return nil
}

func factorDraftValue(param runner.DefinitionParameter, path string, raw json.RawMessage) (*yaml.Node, error) {
	if param.Default == nil && bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	var target any
	switch param.Type {
	case "integer":
		target = new(int64)
	case "number":
		target = new(float64)
	case "boolean":
		target = new(bool)
	case "string":
		target = new(string)
	default:
		return nil, fmt.Errorf("unsupported parameter type %q", param.Type)
	}
	if bytes.Equal(raw, []byte("null")) || json.Unmarshal(raw, target) != nil {
		return nil, fmt.Errorf("%s requires a %s", param.Name, param.Type)
	}
	if enabled, ok := target.(*bool); ok && strings.HasPrefix(path, "params.") {
		target = 0
		if *enabled {
			target = 1
		}
	}
	node := new(yaml.Node)
	if err := node.Encode(target); err != nil {
		return nil, err
	}
	return node, nil
}

func writeFactorDraftParameter(policy *yaml.Node, path string, value *yaml.Node) error {
	parent := policy
	parts := strings.Split(path, ".")
	for i, key := range parts[:len(parts)-1] {
		container, node := parent, draftKey(parent, key)
		if i == 0 {
			container, node = factorDraftSection(policy, key)
		}
		if node == nil {
			if value == nil {
				return nil
			}
			node = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			if err := setDraftKey(container, key, node); err != nil {
				return err
			}
		}
		if !draftEditable(node) {
			return fmt.Errorf("edit YAML directly for %q", path)
		}
		parent = node
	}
	return setDraftKey(parent, parts[len(parts)-1], value)
}

// Check rejects configuration names that leave the project and paths without an inline configuration.
func (a *ParamsArgs) Check() error {
	if len(a.Configs) == 0 {
		return fail.Invalid("configs", "provide inline YAML keyed by a project-relative filename")
	}
	for path := range a.Configs {
		ext := filepath.Ext(path)
		if filepath.IsAbs(path) || tasks.HasParentPathComponent(path) || (ext != ".yml" && ext != ".yaml") {
			return fail.Invalid("configs", "use relative YAML filenames within the project")
		}
	}
	for _, path := range a.Paths {
		if _, ok := a.Configs[path]; !ok {
			return fail.Invalid("paths", "every path must name an inline configuration")
		}
	}
	return nil
}
