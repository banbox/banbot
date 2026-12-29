package mcp

import "slices"

// WithAllowedTools returns a registry restricted to the requested tools. It keeps the server name,
// instructions, resources and prompts; the instructions note that the tool set is restricted.
// Each retained tool still requires its original permission level.
func (r *Registry) WithAllowedTools(allow func(string) bool) *Registry {
	filtered := &Registry{defaults: r.defaults, tools: make(map[string]registeredTool), content: slices.Clone(r.content),
		serverName: r.serverName, instructions: r.instructions, restricted: true}
	for name, tool := range r.tools {
		if allow(name) {
			filtered.tools[name] = tool
		}
	}
	return filtered
}

// ReadOnly returns the registry restricted to the tools that cannot change state: level Read and reachable from
// the local transports. The set follows the tool declarations, so a new read tool needs no list.
func (r *Registry) ReadOnly() *Registry {
	return r.WithAllowedTools(func(name string) bool {
		tool := r.tools[name]
		return tool.Level == Read && tool.Exposure&ExposeLocal != 0
	})
}
