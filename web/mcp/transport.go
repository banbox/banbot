package mcp

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"io"
	"net/http"
	"time"

	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

const HTTPPath = "/api/mcp"

func (r *Registry) RunStdio(ctx context.Context, input io.ReadCloser, output io.Writer, level Level) error {
	return r.server(level, true).Run(ctx, &protocol.IOTransport{Reader: input, Writer: writer{output}})
}

type writer struct{ io.Writer }

func (writer) Close() error { return nil }

// HTTP exposes a fixed privilege level. Authenticate every request, including
// stream connections and session termination, before handing it to the SDK.
func (r *Registry) HTTP(level Level, password string) http.Handler {
	server := r.server(level, false)
	handler := protocol.NewStreamableHTTPHandler(func(*http.Request) *protocol.Server { return server },
		&protocol.StreamableHTTPOptions{
			SessionTimeout: 10 * time.Minute,
		})
	mux := http.NewServeMux()
	expected := sha256.Sum256([]byte(password))
	mux.Handle(HTTPPath, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if password != "" {
			user, supplied, ok := req.BasicAuth()
			hash := sha256.Sum256([]byte(supplied))
			if !ok || user != "banbot" || subtle.ConstantTimeCompare(expected[:], hash[:]) != 1 {
				w.Header().Set("WWW-Authenticate", `Basic realm="BanBot WebUI"`)
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}
		}
		// This endpoint has no browser client. Reject browser Origin headers
		// even on GET, which can open a Streamable HTTP session's SSE channel.
		if req.Header.Get("Origin") != "" {
			http.Error(w, "Origin is not allowed", http.StatusForbidden)
			return
		}
		req.Body = http.MaxBytesReader(w, req.Body, 4<<20)
		handler.ServeHTTP(w, req)
	}))
	return mux
}
