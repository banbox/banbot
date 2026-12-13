// Package research holds the factor workbench and research-run services behind the Web research pages:
// factor YAML drafts, the factor research job runner and the research run workspace. Nothing here depends
// on the Web server; callers hand in explicit Deps.
package research

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/factor/expr"
	"github.com/banbox/banbot/factor/runner"
	"gopkg.in/yaml.v3"
)

const factorYAMLLimit = 1 << 20

func decodeFactorWorkbenchYAML(raw string, target any, strict bool) error {
	if len(raw) > factorYAMLLimit {
		return fmt.Errorf("YAML exceeds 1 MiB")
	}
	decoder := yaml.NewDecoder(strings.NewReader(raw))
	decoder.KnownFields(strict)
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if decoder.Decode(new(yaml.Node)) != io.EOF {
		return fmt.Errorf("expected one YAML document")
	}
	return nil
}

// ValidateExpression compiles a factor expression spec and reports its inputs, outputs, warmup and hash.
func ValidateExpression(specYAML string) (map[string]any, error) {
	var spec expr.Spec
	if err := decodeFactorWorkbenchYAML(specYAML, &spec, true); err != nil {
		return nil, err
	}
	plan, combo, err := runner.CompileDefinition(runner.Config{
		DecisionConfig: runner.DecisionConfig{
			Expressions: &spec,
		},
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"hash": plan.Hash(), "timeframe": plan.TimeFrame(), "schema_version": spec.SchemaVersion,
		"inputs": plan.Inputs(), "outputs": plan.Outputs(), "nodes": plan.NodeCount(),
		"warmup": plan.WarmupLength(), "retention": plan.StateRetention(), "combine": combo,
		"mode": runner.Research, "code_version": core.Version,
	}, nil
}

// DraftRequest is a policy edit: Changes maps a form field to its new text, nil clears the field.
type DraftRequest struct {
	Config  string             `json:"config"`
	Index   *int               `json:"index"`
	Changes map[string]*string `json:"changes"`
}

// DraftPolicy is the form view of one editable policy.
type DraftPolicy struct {
	Index  int               `json:"index"`
	Name   string            `json:"name"`
	Fields map[string]string `json:"fields"`
}

// Draft is the updated YAML (only after changes) and the editable policies.
type Draft struct {
	Config   string        `json:"config,omitempty"`
	Policies []DraftPolicy `json:"policies"`
}

var workbenchDraftFields = []string{
	"definition", "expressions", "portfolio.builder", "portfolio.mode",
	"portfolio.k", "portfolio.long_notional", "portfolio.short_notional",
}

func workbenchYAML(node *yaml.Node) (string, error) {
	var output bytes.Buffer
	encoder := yaml.NewEncoder(&output)
	encoder.SetIndent(2)
	if err := encoder.Encode(node); err != nil {
		return "", err
	}
	return output.String(), encoder.Close()
}

func workbenchPolicyField(policy *yaml.Node, field string) (section string, parent, value *yaml.Node) {
	section, member, nested := strings.Cut(field, ".")
	parent, value = factorDraftSection(policy, section)
	if nested {
		parent, value = value, draftKey(value, member)
		section = member
	}
	return
}

func workbenchFieldValue(field, raw string) (*yaml.Node, error) {
	if field == "expressions" {
		doc := new(yaml.Node)
		if err := decodeFactorWorkbenchYAML(raw, doc, false); err != nil {
			return nil, err
		}
		if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
			return nil, fmt.Errorf("expressions must be a YAML mapping")
		}
		return doc.Content[0], nil
	}
	var value any = raw
	switch field {
	case "portfolio.k":
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("%s requires a positive integer", field)
		}
		value = n
	case "portfolio.long_notional", "portfolio.short_notional":
		n, err := strconv.ParseFloat(raw, 64)
		if err != nil || n < 0 || math.IsNaN(n) || math.IsInf(n, 0) {
			return nil, fmt.Errorf("%s requires a finite nonnegative number", field)
		}
		value = n
	case "portfolio.mode":
		if raw != "full" && raw != "patch" {
			return nil, fmt.Errorf("%s must be full or patch", field)
		}
	}
	node := new(yaml.Node)
	return node, node.Encode(value)
}

func applyWorkbenchField(policy *yaml.Node, field string, raw *string) error {
	key, parent, old := workbenchPolicyField(policy, field)
	if raw == nil && old == nil {
		return nil
	}
	var value *yaml.Node
	if raw != nil {
		var err error
		value, err = workbenchFieldValue(field, *raw)
		if err != nil {
			return err
		}
	}
	if field == "expressions" && old != nil && old.Kind == yaml.MappingNode {
		if !draftEditable(parent) || workbenchHasAnchor(old) {
			return fmt.Errorf("edit expressions with anchors, aliases or merges in the full YAML editor")
		}
		if value != nil {
			value.HeadComment, value.LineComment, value.FootComment = old.HeadComment, old.LineComment, old.FootComment
			*old = *value
			return nil
		}
		// setDraftKey works with scalars and also handles removing an existing key.
		old.Kind = yaml.ScalarNode
	}
	if parent == nil {
		return writeFactorDraftParameter(policy, field, value)
	}
	return setDraftKey(parent, key, value)
}

func workbenchHasAnchor(node *yaml.Node) bool {
	if node.Kind == yaml.AliasNode || node.Anchor != "" || draftKey(node, "<<") != nil {
		return true
	}
	for _, child := range node.Content {
		if workbenchHasAnchor(child) {
			return true
		}
	}
	return false
}

// EditDraft edits fields of one policy of a factor research YAML and returns the updated YAML with the
// editable policies. It only returns text and never saves.
func EditDraft(req DraftRequest) (*Draft, error) {
	doc := new(yaml.Node)
	if err := decodeFactorWorkbenchYAML(req.Config, doc, false); err != nil {
		return nil, err
	}
	if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, fmt.Errorf("expected a YAML mapping with run_policy")
	}
	root := doc.Content[0]
	var fields map[string]any
	if err := root.Decode(&fields); err != nil {
		return nil, err
	}
	list := draftKey(root, "run_policy")
	result := &Draft{Policies: []DraftPolicy{}}
	if list == nil && req.Index == nil && len(req.Changes) == 0 {
		return result, nil
	}
	if !draftEditable(root) || list == nil || list.Kind != yaml.SequenceNode || list.Anchor != "" {
		return nil, fmt.Errorf("expected an explicit run_policy sequence")
	}
	if len(req.Changes) > 0 {
		if req.Index == nil || *req.Index < 0 || *req.Index >= len(list.Content) {
			return nil, fmt.Errorf("select a factor policy")
		}
		policy := list.Content[*req.Index]
		if !workbenchPolicyEditable(policy) {
			return nil, fmt.Errorf("select an editable factor policy")
		}
		matched := 0
		for _, key := range workbenchDraftFields {
			if raw, ok := req.Changes[key]; ok {
				matched++
				if err := applyWorkbenchField(policy, key, raw); err != nil {
					return nil, err
				}
			}
		}
		if matched != len(req.Changes) {
			return nil, fmt.Errorf("unknown factor form field")
		}
		var err error
		result.Config, err = workbenchYAML(doc)
		if err != nil {
			return nil, err
		}
	}
	for i, node := range list.Content {
		if !workbenchPolicyEditable(node) {
			continue
		}
		item := DraftPolicy{Index: i, Name: draftText(node, "name"), Fields: map[string]string{}}
		for _, field := range workbenchDraftFields {
			_, _, value := workbenchPolicyField(node, field)
			if value == nil {
				continue
			}
			if field == "expressions" && value.Kind == yaml.MappingNode {
				raw, err := workbenchYAML(value)
				if err != nil {
					return nil, err
				}
				item.Fields[field] = raw
			} else if value.Kind == yaml.ScalarNode && value.ShortTag() != "!!null" {
				item.Fields[field] = value.Value
			}
		}
		result.Policies = append(result.Policies, item)
	}
	return result, nil
}

func workbenchPolicyEditable(node *yaml.Node) bool {
	legacy := draftKey(node, "factor")
	return draftEditable(node) && draftText(node, "engine") == config.EngineFactor &&
		(legacy == nil || draftEditable(legacy))
}
