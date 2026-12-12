// Package deploy runs and records managed paper deployments. Manager starts child processes of the current
// executable with a private config, assets, journal and lease. Paper builds and checks the deployment
// configuration from the workspace (preview), keeps the previews until they start, and reviews the move of a
// paper deployment to a live account. It knows nothing of HTTP or MCP; web/dev adapts it to routes and tools.
package deploy
