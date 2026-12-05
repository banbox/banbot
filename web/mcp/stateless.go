package mcp

import (
	"net/http"

	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

// StatelessHTTP serves bounded JSON requests on an already authenticated route.
func (r *Registry) StatelessHTTP(level Level) http.Handler {
	server := r.server(level, false)
	return protocol.NewStreamableHTTPHandler(func(*http.Request) *protocol.Server { return server },
		&protocol.StreamableHTTPOptions{
			Stateless: true, JSONResponse: true, MaxRequestBodyBytes: 4 << 20,
		})
}
