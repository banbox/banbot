package setup

import (
	"slices"
	"strconv"

	"github.com/banbox/banbot/web/workspace/fail"
	"gopkg.in/yaml.v3"
)

// reviewLimit bounds the changes a person is asked to approve: a longer list cannot be reviewed.
const reviewLimit = 500

// Change is one setting a YAML save would alter. Before and After are masked like the editor view; a
// changed secret is listed although both sides read as the mask. An absent side is empty.
type Change struct {
	Key    string `json:"key"`
	Before string `json:"before"`
	After  string `json:"after"`
}

// Review describes a YAML save for the person who approves it. State changes when either workspace file does.
type Review struct {
	File    string
	Changes []Change
	State   string
}

// ReviewYAML validates an edit like a save would and lists every setting it alters. It never writes.
func (s *Service) ReviewYAML(file, content, digest string) (Review, error) {
	update, err := s.prepareYAML(file, content, digest)
	if err != nil {
		return Review{}, err
	}
	draft, err := s.LoadDraft()
	if err != nil {
		return Review{}, fail.New(400, err.Error())
	}
	before, maskedBefore, err := leaves(update.raw)
	if err != nil {
		return Review{}, fail.New(400, "Unable to display this YAML safely")
	}
	after, maskedAfter, err := leaves(update.out)
	if err != nil {
		return Review{}, fail.New(400, "Unable to display this YAML safely")
	}
	var keys []string
	for key, value := range before {
		if next, ok := after[key]; !ok || next != value {
			keys = append(keys, key)
		}
	}
	for key := range after {
		if _, ok := before[key]; !ok {
			keys = append(keys, key)
		}
	}
	if len(keys) > reviewLimit {
		return Review{}, fail.New(400, "Too many settings change to review; apply the edit in smaller steps")
	}
	slices.Sort(keys)
	out := Review{File: update.path, Changes: make([]Change, len(keys)), State: draft.Digest()}
	for i, key := range keys {
		out.Changes[i] = Change{Key: key, Before: maskedBefore[key], After: maskedAfter[key]}
	}
	return out, nil
}

// leaves flattens a YAML file into its settings: the stored values, and the same keys as the masked
// editor view shows them.
func leaves(raw []byte) (stored map[string]string, masked map[string]string, err error) {
	root, err := ParseYAML(raw)
	if err != nil {
		return nil, nil, err
	}
	projected, err := ParseYAML(raw)
	if err != nil {
		return nil, nil, err
	}
	if err = ProjectYAML(projected, ""); err != nil {
		return nil, nil, err
	}
	stored, masked = map[string]string{}, map[string]string{}
	var walk func(key string, node, shown *yaml.Node)
	walk = func(key string, node, shown *yaml.Node) {
		// A masked subtree stays masked at every key below it.
		mask := shown.Kind == yaml.ScalarNode && node.Kind != yaml.ScalarNode && shown.Value == Mask
		switch {
		case node.Kind == yaml.MappingNode && len(node.Content) > 0:
			for i := 0; i < len(node.Content); i += 2 {
				child := shown
				if !mask {
					child = shown.Content[i+1]
				}
				walk(key+"/"+node.Content[i].Value, node.Content[i+1], child)
			}
		case node.Kind == yaml.SequenceNode && len(node.Content) > 0:
			for i, item := range node.Content {
				child := shown
				if !mask {
					child = shown.Content[i]
				}
				walk(key+"/"+strconv.Itoa(i), item, child)
			}
		default:
			empty := map[yaml.Kind]string{yaml.MappingNode: "{}", yaml.SequenceNode: "[]"}[node.Kind]
			stored[key] = node.Tag + " " + node.Value + empty
			if shown.Kind == yaml.ScalarNode {
				masked[key] = shown.Value
			} else {
				masked[key] = empty
			}
		}
	}
	walk("", root, projected)
	return stored, masked, nil
}
