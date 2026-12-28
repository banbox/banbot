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
	return r.LocalHTTPWithTokens(level, password, loopback, nil)
}

// TokenVerifier validates an API-key bearer token (see web/mcp/pairing) and
// returns the highest level the token may use.
type TokenVerifier func(secret string) (Level, bool)

type tokenCapKey struct{}

// LocalHTTPWithTokens behaves like LocalHTTPWithLoopbackRegistry and also
// accepts `Authorization: Bearer bbk_...` API keys checked by verify. A token
// never exceeds the level the route would give a Basic-authenticated client.
func (r *Registry) LocalHTTPWithTokens(level Level, password string, loopback *Registry, verify TokenVerifier) http.Handler {
	local, remote := r.leveled(level), r.leveled(Read)
	var private leveledHandlers
	if loopback != nil && password != "" {
		private = loopback.leveled(level)
	}
	return authenticatedHTTP(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		capLevel := level
		if v, ok := req.Context().Value(tokenCapKey{}).(Level); ok {
			capLevel = v
		}
		host, _, _ := net.SplitHostPort(req.RemoteAddr)
		if net.ParseIP(host).IsLoopback() && req.Header.Get("Forwarded") == "" &&
			req.Header.Get("X-Forwarded-For") == "" && req.Header.Get("X-Real-IP") == "" {
			if private != nil && isLoopbackHost(req.Host) {
				private.at(capLevel).ServeHTTP(w, req)
				return
			}
			local.at(capLevel).ServeHTTP(w, req)
			return
		}
		if _, tokenAuth := req.Context().Value(tokenCapKey{}).(Level); password == "" && !tokenAuth {
			http.Error(w, "Remote requests require authentication", http.StatusUnauthorized)
			return
		}
		remote.at(capLevel).ServeHTTP(w, req)
	}), password, verify)
}

// leveledHandlers holds one Streamable HTTP handler per level up to a ceiling.
type leveledHandlers []http.Handler

func (r *Registry) leveled(max Level) leveledHandlers {
	out := make(leveledHandlers, max+1)
	for l := Read; l <= max; l++ {
		out[l] = r.streamable(l)
	}
	return out
}

func (h leveledHandlers) at(level Level) http.Handler {
	return h[max(Read, min(level, Level(len(h)-1)))]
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

func authenticatedHTTP(handler http.Handler, password string, verify ...TokenVerifier) http.Handler {
	var verifier TokenVerifier
	if len(verify) > 0 {
		verifier = verify[0]
	}
	mux := http.NewServeMux()
	expected := sha256.Sum256([]byte(password))
	mux.Handle(HTTPPath, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		// A presented credential must verify: it never falls back to anonymous access.
		authorization, alternate := req.Header.Values("Authorization"), req.Header.Values("X-Authorization")
		secret, isKey := apiKeyBearer(req.Header)
		switch {
		case isKey && verifier != nil && len(alternate) == 0:
			capLevel, valid := verifier(secret)
			if !valid {
				unauthorized(w, "Bearer")
				return
			}
			req = req.WithContext(context.WithValue(req.Context(), tokenCapKey{}, capLevel))
		case password != "":
			user, supplied, ok := req.BasicAuth()
			hash := sha256.Sum256([]byte(supplied))
			if !ok || len(authorization) != 1 || len(alternate) != 0 || user != "banbot" ||
				subtle.ConstantTimeCompare(expected[:], hash[:]) != 1 {
				unauthorized(w, "Basic")
				return
			}
		case len(authorization) != 0 || len(alternate) != 0:
			unauthorized(w, "Bearer")
			return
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

func unauthorized(w http.ResponseWriter, scheme string) {
	realm := "BanBot WebUI"
	if scheme == "Bearer" {
		realm = "BanBot MCP"
	}
	w.Header().Set("WWW-Authenticate", scheme+` realm="`+realm+`"`)
	http.Error(w, "Unauthorized: the credential was not accepted. Check the API key or password "+
		"(an unset environment variable sends a placeholder); a server without a password also accepts "+
		"local requests that send no Authorization header", http.StatusUnauthorized)
}

// apiKeyBearer extracts a Banbot API key from a single Authorization header.
func apiKeyBearer(header http.Header) (string, bool) {
	values := header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	scheme, secret, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || !strings.HasPrefix(secret, "bbk_") {
		return "", false
	}
	return secret, true
}
