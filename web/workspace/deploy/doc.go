// Package deploy runs and records managed paper deployments: child processes of the current
// executable with a private config, assets, journal and lease. It knows nothing of HTTP or MCP;
// web/dev adapts it to routes and tools.
package deploy
