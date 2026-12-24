// Package connect is the shared pairing and API-key service of the dev and live
// servers. Each server decides who may call it (Web login, admin role, password
// re-entry); the code, token listing and revocation flows live here once.
package connect

import (
	"errors"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
)

// StorePath is where API-key tokens live under a data directory.
func StorePath(dataDir string) string { return filepath.Join(dataDir, "mcp", "tokens.json") }

// Service lazily opens the token store of one data directory.
type Service struct {
	mu    sync.Mutex
	dir   func() string
	store *pairing.Store
}

// New creates a service; dir is evaluated when the store is first needed.
func New(dir func() string) *Service { return &Service{dir: dir} }

// Store returns the token store, opening it on first use.
func (s *Service) Store() (*pairing.Store, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.store != nil {
		return s.store, nil
	}
	dir := ""
	if s.dir != nil {
		dir = s.dir()
	}
	if dir == "" {
		return nil, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Reason: "token store is unavailable"}
	}
	store, err := pairing.OpenStore(StorePath(dir), pairing.Policy{})
	if err != nil {
		return nil, &mcp.ToolError{Code: mcp.CodeInternal, Stage: "execution", Reason: "token store is unavailable"}
	}
	s.store = store
	return store, nil
}

// Error converts a pairing failure to the shared API error, keeping its HTTP status.
func Error(err error) error {
	if err == nil {
		return nil
	}
	status := pairing.HTTPStatus(err)
	failure := &mcp.ToolError{Code: mcp.CodeOfStatus(status), Status: status, Stage: "request", Reason: err.Error()}
	var rl *pairing.RateLimitError
	if errors.As(err, &rl) {
		failure.Retryable, failure.RetryAfterMS = true, rl.RetryAfter.Milliseconds()
	}
	return failure
}

// Invalid is the 400 error of malformed pairing input.
func Invalid(field, reason string) error {
	return &mcp.ToolError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: field, Reason: reason}
}

// Issue describes one pairing code to mint.
type Issue struct {
	Audience pairing.Audience
	Creator  pairing.Creator
	Request  pairing.CodeRequest
	Scope    []string
	// Account is the account a live entry belongs to; empty for research entries.
	Account string
	// ServerName and URL are the connection data returned to the client.
	ServerName, URL string
	// Label is used when the request names none.
	DefaultLabel string
	// ExchangeBase is the origin the prompt tells the client to exchange the code at.
	ExchangeBase string
}

// Code mints a single-use pairing code and the prompt a person pastes into an agent client.
func (s *Service) Code(in Issue) (pairing.CodeResponse, error) {
	level, client, ttl, err := in.Request.Resolve()
	if err != nil {
		return pairing.CodeResponse{}, Invalid("request", err.Error())
	}
	store, err := s.Store()
	if err != nil {
		return pairing.CodeResponse{}, err
	}
	label := in.Request.Label
	if label == "" {
		label = pairing.ClientTitle(client) + " " + in.DefaultLabel
	}
	code, err := store.NewCode(in.Creator,
		pairing.Spec{Label: label, Level: level, Audience: in.Audience, Scope: in.Scope, TTL: ttl},
		pairing.Connection{ServerName: in.ServerName, URL: in.URL, Account: in.Account})
	if err != nil {
		return pairing.CodeResponse{}, Error(err)
	}
	tokenTTL, _ := store.Policy().TTL(level, ttl)
	return pairing.CodeResponse{Code: code.Value, ExpiresAt: code.ExpiresAt, TokenTTLSeconds: int64(tokenTTL.Seconds()),
		Level: level.String(), Role: in.Audience, Client: client, ServerName: in.ServerName, URL: in.URL,
		Prompt: pairing.BuildPrompt(pairing.PromptSpec{Lang: in.Request.Lang, Role: in.Audience, ServerName: in.ServerName,
			URL: in.URL, Code: code.Value, Client: client, Level: level, ExpiresAt: code.ExpiresAt,
			Account: in.Account, ExchangeBase: in.ExchangeBase})}, nil
}

// Tokens lists the redacted tokens of an audience; a non-empty owner narrows them to one person.
func (s *Service) Tokens(audience pairing.Audience, owner string) ([]pairing.View, error) {
	store, err := s.Store()
	if err != nil {
		return nil, err
	}
	views, err := store.List()
	if err != nil {
		return nil, &mcp.ToolError{Code: mcp.CodeInternal, Stage: "execution", Reason: "token store is unavailable"}
	}
	out := views[:0:0]
	for _, v := range views {
		if v.Audience == audience && (owner == "" || v.Owner == owner) {
			out = append(out, v)
		}
	}
	return out, nil
}

// Revoke revokes a token. A non-empty owner limits the call to that person's tokens of the audience.
func (s *Service) Revoke(creator pairing.Creator, audience pairing.Audience, owner, id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return Invalid("id", "id is required")
	}
	store, err := s.Store()
	if err != nil {
		return err
	}
	if owner != "" {
		views, _ := store.List()
		found := false
		for _, v := range views {
			found = found || v.ID == id && v.Owner == owner && v.Audience == audience
		}
		if !found {
			return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "token not found"}
		}
	}
	return Error(store.Revoke(creator, id))
}

// Redeem exchanges a pairing code for a token; source is the rate-limit key (client IP).
func (s *Service) Redeem(req pairing.ExchangeRequest, source string) (pairing.ExchangeResponse, error) {
	store, err := s.Store()
	if err != nil {
		return pairing.ExchangeResponse{}, err
	}
	resp, err := store.Redeem(req, source)
	return resp, Error(err)
}

// OriginOf returns scheme://host of a URL, the base a client exchanges its code at.
func OriginOf(raw string) string {
	if u, err := url.Parse(raw); err == nil && u.Host != "" {
		return u.Scheme + "://" + u.Host
	}
	return raw
}

// TokenVerifier lets an MCP HTTP listener accept the API keys issued for audience; an operate key runs
// tools, any other key only reads.
func (s *Service) TokenVerifier(audience pairing.Audience) mcp.TokenVerifier {
	return func(secret string) (mcp.Level, bool) {
		store, err := s.Store()
		if err != nil {
			return mcp.Read, false
		}
		tok, err := store.Verify(secret)
		if err != nil || tok.Audience != audience {
			return mcp.Read, false
		}
		if tok.Level >= pairing.LevelOperate {
			return mcp.Run, true
		}
		return mcp.Read, true
	}
}

// TokenLabels names the API keys of audience by the label given when they were issued.
func (s *Service) TokenLabels(audience pairing.Audience) func(secret string) (string, bool) {
	return func(secret string) (string, bool) {
		store, err := s.Store()
		if err != nil {
			return "", false
		}
		tok, err := store.Verify(secret)
		if err != nil || tok.Audience != audience {
			return "", false
		}
		return tok.Label, true
	}
}

// WithExchange mounts POST /api/connect/exchange next to next. The exchange is unauthenticated by design:
// the pairing code is the credential, single use, fifteen minutes, rate limited per source.
func (s *Service) WithExchange(next http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", next)
	mux.HandleFunc("/api/connect/exchange", func(w http.ResponseWriter, r *http.Request) {
		store, err := s.Store()
		if err != nil {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		store.ExchangeHandler().ServeHTTP(w, r)
	})
	return mux
}
