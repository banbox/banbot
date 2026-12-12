package dev

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/factor/expr"
	"github.com/banbox/banbot/factor/runner"
	"github.com/gofiber/fiber/v2"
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

func factorWorkbenchError(c *fiber.Ctx, status int, err error) error {
	return c.Status(status).JSON(fiber.Map{"msg": err.Error()})
}

// workbenchFail is a failed workbench operation carrying the HTTP status REST answers with.
type workbenchFail struct {
	status int
	err    error
}

func (f *workbenchFail) Error() string { return f.err.Error() }

func failWorkbench(status int, format string, args ...any) error {
	return &workbenchFail{status: status, err: fmt.Errorf(format, args...)}
}

// workbenchReply renders err for REST; a plain error is a 400.
func workbenchReply(c *fiber.Ctx, err error) error {
	var fail *workbenchFail
	if errors.As(err, &fail) {
		return factorWorkbenchError(c, fail.status, fail.err)
	}
	return factorWorkbenchError(c, 400, err)
}

// workbenchToolError maps a workbench failure to the tool error of its status; a plain error is a bad argument.
func workbenchToolError(err error) error {
	var fail *workbenchFail
	if errors.As(err, &fail) {
		return statusToolError(fail.status, fail.err.Error())
	}
	return statusToolError(400, err.Error())
}

type workbenchValidateIn struct {
	Spec string `json:"spec"`
}

func validateWorkbenchExpression(c *fiber.Ctx) error {
	var req workbenchValidateIn
	if err := c.BodyParser(&req); err != nil {
		return factorWorkbenchError(c, 400, fmt.Errorf("invalid expression request"))
	}
	out, err := validateWorkbenchExpressionCore(req)
	if err != nil {
		return factorWorkbenchError(c, 400, err)
	}
	return c.JSON(out)
}

func validateWorkbenchExpressionCore(req workbenchValidateIn) (fiber.Map, error) {
	var spec expr.Spec
	if err := decodeFactorWorkbenchYAML(req.Spec, &spec, true); err != nil {
		return nil, err
	}
	plan, combo, err := runner.CompileDefinition(runner.Config{Expressions: &spec})
	if err != nil {
		return nil, err
	}
	return fiber.Map{"data": fiber.Map{
		"hash": plan.Hash(), "timeframe": plan.TimeFrame(), "schema_version": spec.SchemaVersion,
		"inputs": plan.Inputs(), "outputs": plan.Outputs(), "nodes": plan.NodeCount(),
		"warmup": plan.WarmupLength(), "retention": plan.StateRetention(), "combine": combo,
		"mode": runner.Research, "code_version": core.Version,
	}}, nil
}

type workbenchDraftRequest struct {
	Config  string             `json:"config"`
	Index   *int               `json:"index"`
	Changes map[string]*string `json:"changes"`
}

type workbenchDraftPolicy struct {
	Index  int               `json:"index"`
	Name   string            `json:"name"`
	Fields map[string]string `json:"fields"`
}

type workbenchDraft struct {
	Config   string                 `json:"config,omitempty"`
	Policies []workbenchDraftPolicy `json:"policies"`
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

func editWorkbenchDraft(req workbenchDraftRequest) (*workbenchDraft, error) {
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
	result := &workbenchDraft{Policies: []workbenchDraftPolicy{}}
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
		item := workbenchDraftPolicy{Index: i, Name: draftText(node, "name"), Fields: map[string]string{}}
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

func handleWorkbenchDraft(c *fiber.Ctx) error {
	var req workbenchDraftRequest
	if err := c.BodyParser(&req); err != nil {
		return factorWorkbenchError(c, 400, fmt.Errorf("invalid factor draft request"))
	}
	out, err := handleWorkbenchDraftCore(req)
	if err != nil {
		return factorWorkbenchError(c, 400, err)
	}
	return c.JSON(out)
}

func handleWorkbenchDraftCore(req workbenchDraftRequest) (fiber.Map, error) {
	result, err := editWorkbenchDraft(req)
	if err != nil {
		return nil, err
	}
	return fiber.Map{"data": result}, nil
}
