// Package setup edits the instance configuration files (config.yml, config.local.yml) as YAML nodes:
// parsing, secret masking and restoring, and atomic saves. It has no HTTP or MCP knowledge; web/dev
// adapts it to the setup routes and tools.
package setup
