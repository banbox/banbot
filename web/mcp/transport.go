package mcp

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"io"
	"net"
	"net/http"
	"strings"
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
	return authenticatedHTTP(r.streamable(level), password)
}

// LocalHTTP preserves local research privileges. Authenticated non-loopback
// clients use a separate read-only session namespace.
func (r *Registry) LocalHTTP(level Level, password string) http.Handler {
	return r.LocalHTTPWithLoopbackRegistry(level, password, nil)
}

// LocalHTTPWithLoopbackRegistry uses an additional registry only for direct,
// authenticated connections addressing a loopback host.
func (r *Registry) LocalHTTPWithLoopbackRegistry(level Level, password string, loopback *Registry) http.Handler {
	local, remote := r.streamable(level), r.streamable(Read)
	var private http.Handler
	if loopback != nil && password != "" {
		private = loopback.streamable(level)
	}
	return authenticatedHTTP(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		host, _, _ := net.SplitHostPort(req.RemoteAddr)
		if net.ParseIP(host).IsLoopback() && req.Header.Get("Forwarded") == "" &&
			req.Header.Get("X-Forwarded-For") == "" && req.Header.Get("X-Real-IP") == "" {
			if private != nil && isLoopbackHost(req.Host) {
				private.ServeHTTP(w, req)
				return
			}
			local.ServeHTTP(w, req)
			return
		}
		if password == "" {
			http.Error(w, "Remote requests require authentication", http.StatusUnauthorized)
			return
		}
		remote.ServeHTTP(w, req)
	}), password)
}

func isLoopbackHost(host string) bool {
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	host = strings.Trim(host, "[]")
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

func (r *Registry) streamable(level Level) http.Handler {
	server := r.server(level, false)
	return protocol.NewStreamableHTTPHandler(func(*http.Request) *protocol.Server { return server },
		&protocol.StreamableHTTPOptions{SessionTimeout: 10 * time.Minute})
}

func authenticatedHTTP(handler http.Handler, password string) http.Handler {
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
