// Package hub is the account Hub: it hosts SharedAccounts in one process and serves them to other processes.
//
// Hub registers accounts and routes account commands; HubServer exposes them over a Unix socket
// (POST /v1/<name>, JSON, strict decoding), HubClient is the remote caller, and LocalHubPort is the same
// surface in process without serialization (requests and responses are deep-copied with the JSON view
// semantics of hub_clone.go). Routes are generic hubRoute[Req, Resp] values declared once in hub_routes.go, so
// the socket table, the client methods and the local port cannot drift apart.
//
// Invariants:
//   - The Hub never owns an account's identity: the single-writer rule of execution/account still holds,
//     the Hub only borrows accounts and fails closed when an owner is not ready.
//   - Failures cross the wire as fixed codes (hubFault); error text, which may carry credentials, never does.
//   - Embedded (LocalHubPort) and remote (HubClient) callers see identical results and rejections
//     (TestHubPortParity*).
//   - See HUB.md for the cut-over boundary and recovery behavior.
//   - This package imports execution/account and below; it never imports execution/venue.
package hub
