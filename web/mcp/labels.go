package mcp

import "strings"

// LabelDescriptions prefixes every tool description with label, for example
// "[research]" or "[live]", so a client that mounts several servers can tell
// where a tool runs. Descriptions that already carry the label are kept, which
// makes the call idempotent. Call it after the last Register.
func (r *Registry) LabelDescriptions(label string) {
	prefix := label + " "
	for name, tool := range r.tools {
		if strings.HasPrefix(tool.Description, prefix) {
			continue
		}
		tool.Description = prefix + tool.Description
		r.tools[name] = tool
	}
}
