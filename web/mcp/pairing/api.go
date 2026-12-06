package pairing

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// CodeRequest is the JSON body of the "create pairing code" endpoints that the
// research Web UI and the live dashboard expose to a logged-in person.
type CodeRequest struct {
	Level    string   `json:"level"`     // read | operate | trade (default read)
	Client   string   `json:"client"`    // claude-code, codex, ... (default generic)
	TTLHours float64  `json:"ttl_hours"` // token lifetime; 0 = policy default
	Lang     string   `json:"lang"`      // zh | en
	Label    string   `json:"label"`
	Scope    []string `json:"scope"`    // accounts or nodes; live defaults to the current account
	BaseURL  string   `json:"base_url"` // public origin (+ path prefix) of this server, live only
	Password string   `json:"password"` // live only: dashboard password re-entry
}

// CodeResponse is returned to the UI.
type CodeResponse struct {
	Code            string    `json:"code"`
	ExpiresAt       time.Time `json:"expires_at"`
	TokenTTLSeconds int64     `json:"token_ttl_seconds"`
	Level           string    `json:"level"`
	Role            Audience  `json:"role"`
	Client          string    `json:"client"`
	ServerName      string    `json:"server_name"`
	URL             string    `json:"url"`
	Prompt          string    `json:"prompt"`
}

// ExchangeRequest is the JSON body of POST {base}/api/connect/exchange.
type ExchangeRequest struct {
	Code string `json:"code"`
	// Preview returns the grant without redeeming the code or issuing a token.
	Preview bool `json:"preview,omitempty"`
}

// Resolve validates the client/level/ttl fields of a request.
func (r CodeRequest) Resolve() (level Level, client string, ttl time.Duration, err error) {
	if level, err = ParseLevel(r.Level); err != nil {
		return
	}
	var ok bool
	if client, ok = NormalizeClient(r.Client); !ok {
		err = errors.New("unknown client " + strconv.Quote(r.Client))
		return
	}
	if r.TTLHours < 0 || r.TTLHours > 24*365 {
		err = errors.New("invalid ttl_hours")
		return
	}
	ttl = time.Duration(r.TTLHours * float64(time.Hour))
	return
}

// HTTPStatus maps package errors to HTTP status codes.
func HTTPStatus(err error) int {
	switch {
	case errors.Is(err, ErrNotHuman), errors.Is(err, ErrLevelExceeded):
		return http.StatusForbidden
	case errors.Is(err, ErrRateLimited):
		return http.StatusTooManyRequests
	case errors.Is(err, ErrInvalidCode):
		return http.StatusUnauthorized
	case errors.Is(err, ErrNotFound):
		return http.StatusNotFound
	}
	return http.StatusBadRequest
}

// ValidBaseURL checks a user-supplied server origin: http(s), a host, no
// credentials, query or fragment. It returns the URL without a trailing slash.
func ValidBaseURL(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("base_url must be an http(s) URL without credentials, query or fragment")
	}
	return strings.TrimRight(u.String(), "/"), nil
}

// ExchangeHandler serves POST /api/connect/exchange for net/http servers. The
// rate-limit source is the TCP peer address; servers behind a trusted proxy
// should call Store.Exchange themselves with the real client IP.
func (s *Store) ExchangeHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req ExchangeRequest
		body := http.MaxBytesReader(w, r.Body, 4096)
		d := json.NewDecoder(body)
		d.DisallowUnknownFields()
		if d.Decode(&req) != nil || d.Decode(new(any)) != io.EOF {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		source := r.RemoteAddr
		if i := strings.LastIndex(source, ":"); i > 0 {
			source = source[:i]
		}
		resp, err := s.redeem(req, source)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			var rl *RateLimitError
			if errors.As(err, &rl) {
				w.Header().Set("Retry-After", strconv.Itoa(int(rl.RetryAfter.Seconds())+1))
			}
			w.WriteHeader(HTTPStatus(err))
			_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(resp)
	})
}

func (s *Store) redeem(req ExchangeRequest, source string) (ExchangeResponse, error) {
	if req.Preview {
		return s.Preview(req.Code, source)
	}
	return s.Exchange(req.Code, source)
}

// Redeem is Exchange or Preview depending on req.Preview.
func (s *Store) Redeem(req ExchangeRequest, source string) (ExchangeResponse, error) {
	return s.redeem(req, source)
}
