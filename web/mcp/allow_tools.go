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
