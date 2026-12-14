// Package profile reads rule profiles and patches from YAML into the plain Go structures package rule works on,
// and carries the embedded profiles. It is the only place that depends on a YAML parser; package rule itself
// imports the standard library only.
package profile

import (
	"bytes"
	"embed"
	"fmt"

	"github.com/banbox/banbot/market/rule"
	"gopkg.in/yaml.v3"
)

//go:embed profiles/*.yml
var profileFS embed.FS

// file is the YAML schema of a profile.
type file struct {
	Name     string     `yaml:"name"`
	Extends  string     `yaml:"extends"`
	Desc     string     `yaml:"desc"`
	Timezone string     `yaml:"timezone"`
	Caps     *capsFile  `yaml:"capabilities"`
	Default  yaml.Node  `yaml:"default"`
	Rules    []ruleFile `yaml:"rules"`
}

// capsFile is the `capabilities` block of a profile.
type capsFile struct {
	AdjFactors   bool `yaml:"adj_factors"`
	Continuous   bool `yaml:"continuous"`
	Options      bool `yaml:"options"`
	Fundamentals bool `yaml:"fundamentals"`
	Evidence     struct {
		E2E   []string `yaml:"e2e"`
		Rules []string `yaml:"rules"`
		Paper []string `yaml:"paper"`
	} `yaml:"evidence"`
}

type ruleFile struct {
	Match matchFile `yaml:"match"`
	Set   yaml.Node `yaml:"set"`
}

type matchFile struct {
	Symbol  strList `yaml:"symbol"`
	Product strList `yaml:"product"`
	Asset   strList `yaml:"asset"`
	Scope   strList `yaml:"scope"`
	Kind    strList `yaml:"kind"`
	Inverse *bool   `yaml:"inverse"`
}

// strList decodes a scalar or a sequence of scalars.
type strList []string

func (s *strList) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		*s = strList{n.Value}
		return nil
	}
	var v []string
	if err := n.Decode(&v); err != nil {
		return err
	}
	*s = v
	return nil
}

// ParseDoc decodes one profile document. Unknown keys are an error.
func ParseDoc(data []byte) (*rule.ProfileDoc, error) {
	var f file
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("rule: parse profile: %w", err)
	}
	doc := &rule.ProfileDoc{Name: f.Name, Extends: f.Extends, Desc: f.Desc, Timezone: f.Timezone}
	if c := f.Caps; c != nil {
		doc.Capabilities = &rule.Capabilities{AdjFactors: c.AdjFactors, Continuous: c.Continuous, Options: c.Options, Fundamentals: c.Fundamentals,
			Evidence: rule.Evidence{E2E: c.Evidence.E2E, Rules: c.Evidence.Rules, Paper: c.Evidence.Paper}}
	}
	var err error
	if doc.Default, err = body(&f.Default); err != nil {
		return nil, fmt.Errorf("rule: profile %q default: %w", f.Name, err)
	}
	for i := range f.Rules {
		r := &f.Rules[i]
		set, err := body(&r.Set)
		if err != nil {
			return nil, fmt.Errorf("rule: profile %q rule %d: %w", f.Name, i+1, err)
		}
		m := &r.Match
		doc.Rules = append(doc.Rules, rule.RuleDoc{
			Match: rule.Match{Symbol: m.Symbol, Product: m.Product, Asset: m.Asset, Scope: m.Scope, Kind: m.Kind, Inverse: m.Inverse},
			Set:   set,
		})
	}
	return doc, nil
}

// Load parses one profile document and adds it to r (see rule.Resolver.Load).
func Load(r *rule.Resolver, data []byte) error {
	doc, err := ParseDoc(data)
	if err != nil {
		return err
	}
	return r.Load(doc)
}

// NewResolver returns a resolver holding the embedded profiles.
func NewResolver() (*rule.Resolver, error) {
	r := rule.NewEmptyResolver()
	files, err := profileFS.ReadDir("profiles")
	if err != nil {
		return nil, err
	}
	for _, f := range files {
		data, err := profileFS.ReadFile("profiles/" + f.Name())
		if err != nil {
			return nil, err
		}
		if err = Load(r, data); err != nil {
			return nil, fmt.Errorf("%s: %w", f.Name(), err)
		}
	}
	return r, nil
}

// ParsePatch parses a YAML or JSON rule body such as `{sizing: {lot: 200}}`. Unknown keys are an error.
func ParsePatch(data []byte) (*rule.Patch, error) {
	var n yaml.Node
	if err := yaml.Unmarshal(data, &n); err != nil {
		return nil, fmt.Errorf("rule: parse patch: %w", err)
	}
	tree, err := body(&n)
	if err != nil {
		return nil, fmt.Errorf("rule: parse patch: %w", err)
	}
	return rule.NewPatch(tree)
}

// body converts a rule body node to a tree; an empty or null node is a nil tree.
func body(n *yaml.Node) (rule.Tree, error) {
	v, err := toTree(n)
	if err != nil || v == nil {
		return nil, err
	}
	t, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("a rule body must be a mapping")
	}
	return t, nil
}

// toTree converts a node to nested map[string]any, []any and scalars. Scalars other than numbers and booleans
// stay text (a YAML timestamp is the date string a rule compares itself).
func toTree(n *yaml.Node) (any, error) {
	for n != nil && (n.Kind == yaml.DocumentNode || n.Kind == yaml.AliasNode) {
		if n.Kind == yaml.AliasNode {
			n = n.Alias
		} else if len(n.Content) > 0 {
			n = n.Content[0]
		} else {
			return nil, nil
		}
	}
	if n == nil || n.Kind == 0 {
		return nil, nil
	}
	switch n.Kind {
	case yaml.MappingNode:
		m := make(map[string]any, len(n.Content)/2)
		for i := 0; i+1 < len(n.Content); i += 2 {
			v, err := toTree(n.Content[i+1])
			if err != nil {
				return nil, err
			}
			m[n.Content[i].Value] = v
		}
		return m, nil
	case yaml.SequenceNode:
		s := make([]any, len(n.Content))
		for i, c := range n.Content {
			v, err := toTree(c)
			if err != nil {
				return nil, err
			}
			s[i] = v
		}
		return s, nil
	}
	switch n.ShortTag() {
	case "!!null":
		return nil, nil
	case "!!int", "!!float", "!!bool":
		var v any
		if err := n.Decode(&v); err != nil {
			return nil, err
		}
		return v, nil
	}
	return n.Value, nil
}
