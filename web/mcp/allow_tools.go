package mcp

// WithAllowedTools returns a registry restricted to the requested tools.
// Each retained tool still requires its original permission level.
func (r *Registry) WithAllowedTools(allow func(string) bool) *Registry {
	filtered := &Registry{defaults: r.defaults, tools: make(map[string]registeredTool)}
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
