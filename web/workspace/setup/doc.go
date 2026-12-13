// Package setup edits the instance configuration files (config.yml, config.local.yml) as YAML nodes:
// parsing, secret masking and restoring, and atomic saves. On top of that, Service reads the layered configuration (files, --config, --config-data) as a Draft and serves
// the structured form, the masked YAML editor, connection probes and first-run onboarding status. It has no HTTP or
// MCP knowledge; web/dev adapts it to the setup operations.
package setup
