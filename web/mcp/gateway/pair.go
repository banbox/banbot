package gateway

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
)

// ExchangePath redeems a one-time pairing code for a fleet token.
const ExchangePath = "/api/connect/exchange"

// ServerName is the protocol and client-entry name of the gateway.
const ServerName = mcp.ServerFleet

// pairedWriteActions maps a pairing level to the approval-request tools the token may forward.
// Tokens never get approve, reject, execute or kill-switch reset.
func pairedWriteActions(level pairing.Level) []string {
	switch level {
	case pairing.LevelTrade:
		return WriteActions()
	case pairing.LevelOperate:
		return []string{"set_trading_switch", "close_order", "trip_kill_switch", "get_operation", "list_operations"}
	}
	return nil
}

// authenticate resolves a bearer token from the static client token file or the pairing store.
func (g *Gateway) authenticate(r *http.Request) (tokenRecord, bool) {
	raw, ok := bearerToken(r)
	if !ok {
		return tokenRecord{}, false
	}
	if g.pairing != nil && strings.HasPrefix(raw, pairing.APIKeyPrefix) {
		return g.pairedPrincipal(raw)
	}
	return g.auth.authenticateSecret(raw)
}

// pairedPrincipal turns a pairing token into grants over the reverse-registered nodes.
// Static pull nodes do not declare accounts, so pairing tokens never reach them.
func (g *Gateway) pairedPrincipal(secret string) (tokenRecord, bool) {
	token, err := g.pairing.Verify(secret)
	if err != nil || token.Audience != pairing.AudienceFleet || g.nodeAuth == nil {
		return tokenRecord{}, false
	}
	reg, err := g.nodeAuth.read()
	if err != nil {
		return tokenRecord{}, false
	}
	now := time.Now()
	grants := make(map[string][]string)
	for _, entry := range reg.Tokens {
		if !now.Before(entry.ExpiresAt) || slices.Contains(reg.Revoked, entry.Digest) || !token.InScope(entry.NodeID) ||
			g.nodes[entry.NodeID] != nil {
			continue
		}
		for _, account := range entry.Accounts {
			if !slices.Contains(grants[entry.NodeID], account) {
				grants[entry.NodeID] = append(grants[entry.NodeID], account)
			}
		}
	}
	if len(grants) == 0 {
		return tokenRecord{}, false
	}
	actions := pairedWriteActions(token.Level)
	var writes map[string][]string
	if len(actions) > 0 {
		writes = make(map[string][]string, len(grants))
		for id := range grants {
			writes[id] = actions
		}
	}
	subject := "pair-" + token.ID
	if !ValidIdentity(subject) {
		return tokenRecord{}, false
	}
	return tokenRecord{Digest: digestOf(secret), Subject: subject, Audience: g.auth.audience, IssuedAt: token.Created,
		ExpiresAt: token.Expires, Grants: grants, WriteActions: writes}, true
}

func (g *Gateway) serveExchange(w http.ResponseWriter, r *http.Request) {
	if g.proxied {
		// Behind a trusted proxy the peer address is the proxy; use the last forwarded entry it appended.
		if values := r.Header.Values("X-Forwarded-For"); len(values) > 0 {
			parts := strings.Split(values[len(values)-1], ",")
			if ip, err := netip.ParseAddr(strings.TrimSpace(parts[len(parts)-1])); err == nil {
				r.RemoteAddr = netip.AddrPortFrom(ip, 0).String()
			}
		}
	}
	g.pairing.ExchangeHandler().ServeHTTP(w, r)
}

// CodePath mints a pairing code for the operator. It needs the gateway admin token.
const CodePath = "/api/connect/code"

func (g *Gateway) serveCode(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	raw, ok := adminBearer(r)
	sum := sha256.Sum256([]byte(raw))
	if !ok || subtle.ConstantTimeCompare(sum[:], g.adminDigest[:]) != 1 || len(r.Header.Values("Origin")) != 0 {
		w.Header().Set("WWW-Authenticate", `Bearer realm="banbot-admin"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req pairing.CodeRequest
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
	d.DisallowUnknownFields()
	if d.Decode(&req) != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	level, client, ttl, err := req.Resolve()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	scope := req.Scope
	for _, id := range scope {
		if !ValidIdentity(id) {
			http.Error(w, "invalid node scope", http.StatusBadRequest)
			return
		}
	}
	code, url, err := g.NewPairingCode(level, scope, ttl, req.Label)
	if err != nil {
		http.Error(w, err.Error(), pairing.HTTPStatus(err))
		return
	}
	tokenTTL, err := g.pairing.Policy().TTL(level, ttl)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	prompt := pairing.BuildPrompt(pairing.PromptSpec{Lang: req.Lang, Role: pairing.AudienceFleet, ServerName: ServerName, URL: url,
		Code: code.Value, Client: client, Level: level, ExpiresAt: code.ExpiresAt, ExchangeBase: g.public})
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(pairing.CodeResponse{Code: code.Value, ExpiresAt: code.ExpiresAt, TokenTTLSeconds: int64(tokenTTL.Seconds()),
		Level: level.String(), Role: pairing.AudienceFleet, Client: client, ServerName: ServerName, URL: url, Prompt: prompt})
}

func adminBearer(r *http.Request) (string, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	scheme, raw, ok := strings.Cut(values[0], " ")
	return raw, ok && strings.EqualFold(scheme, "Bearer") && validSecret(raw)
}

// NewPairingCode mints a one-time code for an Agent. The admin token proves the person at the keyboard.
func (g *Gateway) NewPairingCode(level pairing.Level, scope []string, ttl time.Duration, label string) (pairing.Code, string, error) {
	if g.pairing == nil {
		return pairing.Code{}, "", errors.New("pairing is not configured (set pairing_file, public_url and an admin token)")
	}
	url := g.public + mcp.HTTPPath
	code, err := g.pairing.NewCode(pairing.Creator{Name: "gateway-admin", Human: true, MaxLevel: pairing.LevelTrade},
		pairing.Spec{Label: label, Level: level, Audience: pairing.AudienceFleet, Scope: scope, TTL: ttl},
		pairing.Connection{ServerName: ServerName, URL: url})
	return code, url, err
}

// RequestPairingCode asks a running gateway (from its configuration file) for a pairing code.
func RequestPairingCode(configPath string, req pairing.CodeRequest) (pairing.CodeResponse, error) {
	var cfg settings
	if err := readJSONFile(configPath, &cfg); err != nil {
		return pairing.CodeResponse{}, errors.New("cannot read gateway configuration")
	}
	admin, err := ReadSecret(cfg.AdminTokenEnv, cfg.AdminTokenFile)
	if err != nil {
		return pairing.CodeResponse{}, errors.New("cannot read the gateway admin token")
	}
	host, port, err := net.SplitHostPort(cfg.Listen)
	if err != nil {
		return pairing.CodeResponse{}, errors.New("invalid gateway listen address")
	}
	if ip, _ := netip.ParseAddr(host); host == "" || ip.IsUnspecified() {
		host = "127.0.0.1"
	}
	body, _ := json.Marshal(req)
	httpReq, err := http.NewRequest(http.MethodPost, "http://"+net.JoinHostPort(host, port)+CodePath, bytes.NewReader(body))
	if err != nil {
		return pairing.CodeResponse{}, err
	}
	httpReq.Header.Set("Authorization", "Bearer "+admin)
	httpReq.Header.Set("Content-Type", "application/json")
	res, err := (&http.Client{Timeout: 10 * time.Second}).Do(httpReq)
	if err != nil {
		return pairing.CodeResponse{}, errors.New("cannot reach the gateway; is it running?")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		return pairing.CodeResponse{}, fmt.Errorf("gateway refused the request (%d): %s", res.StatusCode, strings.TrimSpace(string(msg)))
	}
	var out pairing.CodeResponse
	if err := json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&out); err != nil {
		return pairing.CodeResponse{}, errors.New("invalid gateway response")
	}
	return out, nil
}
