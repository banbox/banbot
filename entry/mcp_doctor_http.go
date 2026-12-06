package entry

import (
	"net/http"

	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

func protocolClient() *protocol.Client {
	return protocol.NewClient(&protocol.Implementation{Name: "banbot-mcp-doctor", Version: "1"}, nil)
}

func protocolHTTPTransport(endpoint string, client *http.Client) protocol.Transport {
	return &protocol.StreamableClientTransport{Endpoint: endpoint, HTTPClient: client, MaxRetries: -1, DisableStandaloneSSE: true}
}
