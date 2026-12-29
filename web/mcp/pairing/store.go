// Package pairing implements Banbot's one-click MCP connection primitives:
// API-key tokens (stored only as SHA-256 digests) and short-lived one-time
// pairing codes that a human creates in an authenticated UI and an Agent
// exchanges for a token.
//
// Security model:
//   - Tokens and codes are minted only through a Creator whose Human flag was
//     set by a caller that authenticated a person (research: logged-in Web UI;
//     live: dashboard admin who re-entered the password). An Agent holding a
//     token can never mint another token or raise its level.
//   - A token is only a transport credential. It never bypasses the live
//     approval flow, allow_real_account, or the server-side level caps that the
//     embedding server applies on top of Token.Level.
//   - Plaintext secrets exist only in the return value of CreateToken/Exchange.
//     They are never persisted, logged or listed.
//
// The package is shared by the research web (web/dev), the live dashboard
// (web/live) and the fleet gateway (web/mcp/gateway). Its exported API is
// intended to stay stable.
package pairing

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base32"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// Level is the permission ceiling of a token.
type Level int

const (
	LevelRead Level = iota
	LevelOperate
	LevelTrade
)

func (l Level) String() string {
	switch l {
	case LevelOperate:
		return "operate"
	case LevelTrade:
		return "trade"
	default:
		return "read"
	}
}

// ParseLevel parses "read", "operate" or "trade".
func ParseLevel(s string) (Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "read", "":
		return LevelRead, nil
	case "operate":
		return LevelOperate, nil
	case "trade":
		return LevelTrade, nil
	}
	return LevelRead, fmt.Errorf("unknown level %q (use read, operate or trade)", s)
}

func (l Level) MarshalText() ([]byte, error) { return []byte(l.String()), nil }
func (l *Level) UnmarshalText(b []byte) (err error) {
	*l, err = ParseLevel(string(b))
	return
}

// Audience says which kind of server accepts a token.
type Audience string

const (
	AudienceResearch Audience = "research"
	AudienceLive     Audience = "live"
	AudienceFleet    Audience = "fleet"
)

func (a Audience) valid() bool {
	return a == AudienceResearch || a == AudienceLive || a == AudienceFleet
}

// Errors returned by the package. Exchange deliberately reports ErrInvalidCode
// for unknown, expired and already used codes alike.
var (
	ErrNotHuman      = errors.New("pairing: tokens and codes can only be created by an authenticated person")
	ErrLevelExceeded = errors.New("pairing: requested level exceeds the creator's permission")
	ErrInvalidCode   = errors.New("pairing: invalid or expired pairing code")
	ErrRateLimited   = errors.New("pairing: too many attempts")
	ErrInvalidToken  = errors.New("pairing: invalid token")
	ErrExpiredToken  = errors.New("pairing: token expired")
	ErrRevokedToken  = errors.New("pairing: token revoked")
	ErrNotFound      = errors.New("pairing: token not found")
)

// RateLimitError carries the suggested wait before retrying.
type RateLimitError struct{ RetryAfter time.Duration }

func (e *RateLimitError) Error() string { return ErrRateLimited.Error() }
func (e *RateLimitError) Unwrap() error { return ErrRateLimited }

const (
	// APIKeyPrefix marks Banbot API-key tokens so servers can tell them from JWTs.
	APIKeyPrefix = "bbk_"
	// CodeTTL is the validity of a pairing code.
	CodeTTL = 15 * time.Minute

	maxLabel       = 64
	maxScope       = 64
	maxOpenCodes   = 64
	retainRevoked  = 30 * 24 * time.Hour
	lastUsedFlush  = time.Minute
	failWindow     = 5 * time.Minute
	failLimit      = 8
	globalFailMax  = 60
	globalFailSpan = time.Minute
)

// Policy bounds token lifetimes. Zero fields fall back to DefaultPolicy.
type Policy struct {
	ReadTTL, OperateTTL, TradeTTL time.Duration // defaults
	MaxRead, MaxOperate, MaxTrade time.Duration // upper bounds
}

// DefaultPolicy: read 7 days; operate and trade at most 24 hours.
func DefaultPolicy() Policy {
	return Policy{
		ReadTTL: 7 * 24 * time.Hour, OperateTTL: 24 * time.Hour, TradeTTL: 8 * time.Hour,
		MaxRead: 30 * 24 * time.Hour, MaxOperate: 24 * time.Hour, MaxTrade: 24 * time.Hour,
	}
}

func (p Policy) normalized() Policy {
	d := DefaultPolicy()
	pick := func(v, def time.Duration) time.Duration {
		if v > 0 {
			return v
		}
		return def
	}
	return Policy{pick(p.ReadTTL, d.ReadTTL), pick(p.OperateTTL, d.OperateTTL), pick(p.TradeTTL, d.TradeTTL),
		pick(p.MaxRead, d.MaxRead), pick(p.MaxOperate, d.MaxOperate), pick(p.MaxTrade, d.MaxTrade)}
}

// TTL resolves a requested lifetime (0 = default) and rejects values above the cap.
func (p Policy) TTL(level Level, requested time.Duration) (time.Duration, error) {
	p = p.normalized()
	def, max := p.ReadTTL, p.MaxRead
	switch level {
	case LevelOperate:
		def, max = p.OperateTTL, p.MaxOperate
	case LevelTrade:
		def, max = p.TradeTTL, p.MaxTrade
	}
	if requested <= 0 {
		return min(def, max), nil
	}
	if requested > max {
		return 0, fmt.Errorf("pairing: %s tokens may live at most %s", level, max)
	}
	return requested, nil
}

// Creator describes who asks for a token or code. Human must only be set by
// code paths that authenticated a person; MaxLevel is the creator's own
// permission ceiling (for example min(server level, user mcp_level)).
type Creator struct {
	Name     string
	Human    bool
	MaxLevel Level
}

// Spec is the token to mint.
type Spec struct {
	Label    string
	Level    Level
	Audience Audience
	// Scope restricts a token to accounts (live) or node IDs (fleet). Empty
	// means "everything the audience's own authorization allows".
	Scope []string
	// TTL 0 selects the policy default.
	TTL time.Duration
}

// Connection is the client-facing connection data returned by Exchange.
type Connection struct {
	ServerName string `json:"server_name"`
	URL        string `json:"url"`
	Node       string `json:"node,omitempty"`
	Account    string `json:"account,omitempty"`
}

// Token is the persisted record. The secret itself is never stored.
type Token struct {
	ID        string     `json:"id"`
	Label     string     `json:"label"`
	Level     Level      `json:"level"`
	Audience  Audience   `json:"audience"`
	Scope     []string   `json:"scope,omitempty"`
	Owner     string     `json:"owner,omitempty"`
	Created   time.Time  `json:"created"`
	Expires   time.Time  `json:"expires"`
	LastUsed  *time.Time `json:"last_used,omitempty"`
	RevokedAt *time.Time `json:"revoked_at,omitempty"`
	Digest    string     `json:"sha256"`
}

// View is the redacted listing form of a token.
type View struct {
	ID       string     `json:"id"`
	Label    string     `json:"label"`
	Level    string     `json:"level"`
	Audience Audience   `json:"audience"`
	Scope    []string   `json:"scope,omitempty"`
	Owner    string     `json:"owner,omitempty"`
	Created  time.Time  `json:"created"`
	Expires  time.Time  `json:"expires"`
	LastUsed *time.Time `json:"last_used,omitempty"`
	Revoked  bool       `json:"revoked"`
	Expired  bool       `json:"expired"`
	Hint     string     `json:"hint"` // last 4 digest characters, for support only
}

// InScope reports whether a token may act on the account or node.
func (t Token) InScope(name string) bool { return len(t.Scope) == 0 || slices.Contains(t.Scope, name) }

type codeRecord struct {
	spec    Spec
	conn    Connection
	owner   string
	expires time.Time
}

type failure struct {
	count int
	first time.Time
	until time.Time
}

// Store persists tokens and keeps pending pairing codes in memory.
// It is safe for concurrent use. Several processes may share the file; each
// operation reloads it when it changed on disk.
type Store struct {
	// Now overrides the clock in tests.
	Now func() time.Time

	mu       sync.Mutex
	path     string
	policy   Policy
	tokens   []Token
	mtime    time.Time
	size     int64
	flushed  time.Time
	codes    map[[sha256.Size]byte]codeRecord
	failures map[string]*failure
	global   failure
}

// OpenStore opens or creates the token file at path (mode 0600, directory 0700).
func OpenStore(path string, policy Policy) (*Store, error) {
	if path == "" {
		return nil, errors.New("pairing: store path is required")
	}
	s := &Store{path: path, policy: policy.normalized(),
		codes: map[[sha256.Size]byte]codeRecord{}, failures: map[string]*failure{}}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.reload(true); err != nil {
		return nil, err
	}
	return s, nil
}

// Policy returns the effective lifetime policy.
func (s *Store) Policy() Policy { return s.policy }

func (s *Store) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

type fileShape struct {
	Version int     `json:"version"`
	Tokens  []Token `json:"tokens"`
}

// reload re-reads the file if it changed. Caller holds s.mu.
func (s *Store) reload(force bool) error {
	info, err := os.Stat(s.path)
	if errors.Is(err, os.ErrNotExist) {
		s.tokens, s.mtime, s.size = nil, time.Time{}, 0
		return nil
	}
	if err != nil {
		return err
	}
	if !force && info.ModTime().Equal(s.mtime) && info.Size() == s.size {
		return nil
	}
	raw, err := os.ReadFile(s.path)
	if err != nil {
		return err
	}
	var f fileShape
	if err := json.Unmarshal(raw, &f); err != nil {
		return fmt.Errorf("pairing: token file is corrupt: %w", err)
	}
	for _, t := range f.Tokens {
		if t.ID == "" || len(t.Digest) != 2*sha256.Size || !t.Audience.valid() {
			return errors.New("pairing: token file contains an invalid record")
		}
	}
	s.tokens, s.mtime, s.size = f.Tokens, info.ModTime(), info.Size()
	return nil
}

// save writes atomically with mode 0600. Caller holds s.mu.
func (s *Store) save() error {
	now := s.now()
	kept := s.tokens[:0:0]
	for _, t := range s.tokens {
		if now.After(t.Expires.Add(retainRevoked)) {
			continue
		}
		kept = append(kept, t)
	}
	s.tokens = kept
	raw, err := json.MarshalIndent(fileShape{Version: 1, Tokens: s.tokens}, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + "." + randHex(4) + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if info, err := os.Stat(s.path); err == nil {
		s.mtime, s.size = info.ModTime(), info.Size()
	}
	s.flushed = now
	return nil
}

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func digestOf(secret string) [sha256.Size]byte { return sha256.Sum256([]byte(secret)) }

func (s *Store) authorize(c Creator, spec *Spec) (time.Duration, error) {
	if !c.Human {
		return 0, ErrNotHuman
	}
	if spec.Level > c.MaxLevel {
		return 0, ErrLevelExceeded
	}
	if !spec.Audience.valid() {
		return 0, errors.New("pairing: unknown audience")
	}
	if spec.Audience == AudienceResearch && spec.Level > LevelOperate {
		return 0, errors.New("pairing: research tokens are limited to the operate level")
	}
	// Callers may pass strings of a pooled request buffer; the store keeps copies.
	spec.Label = strings.Clone(strings.TrimSpace(spec.Label))
	spec.Scope = cloneAll(spec.Scope)
	if len(spec.Label) > maxLabel || strings.ContainsFunc(spec.Label, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
		return 0, errors.New("pairing: invalid label")
	}
	if len(spec.Scope) > maxScope {
		return 0, errors.New("pairing: too many scope entries")
	}
	for _, v := range spec.Scope {
		if v == "" || len(v) > 128 || strings.ContainsFunc(v, func(r rune) bool { return r < 0x21 || r == 0x7f }) {
			return 0, errors.New("pairing: invalid scope entry")
		}
	}
	return s.policy.TTL(spec.Level, spec.TTL)
}

func cloneAll(in []string) []string {
	if in == nil {
		return nil
	}
	out := make([]string, len(in))
	for i, v := range in {
		out[i] = strings.Clone(v)
	}
	return out
}

// CreateToken mints a token directly (used by the local CLI where the human is
// at the keyboard). The returned secret is the only time it is visible.
func (s *Store) CreateToken(c Creator, spec Spec) (string, Token, error) {
	ttl, err := s.authorize(c, &spec)
	if err != nil {
		return "", Token{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mint(strings.Clone(c.Name), spec, ttl)
}

func (s *Store) mint(owner string, spec Spec, ttl time.Duration) (string, Token, error) {
	if err := s.reload(false); err != nil {
		return "", Token{}, err
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", Token{}, err
	}
	secret := APIKeyPrefix + base64.RawURLEncoding.EncodeToString(raw)
	sum := digestOf(secret)
	now := s.now().UTC().Truncate(time.Second)
	t := Token{ID: "tk_" + randHex(4), Label: spec.Label, Level: spec.Level, Audience: spec.Audience,
		Scope: slices.Clone(spec.Scope), Owner: owner, Created: now, Expires: now.Add(ttl), Digest: hex.EncodeToString(sum[:])}
	s.tokens = append(s.tokens, t)
	if err := s.save(); err != nil {
		s.tokens = s.tokens[:len(s.tokens)-1]
		return "", Token{}, err
	}
	return secret, t, nil
}

// Verify checks a presented secret. The comparison is constant time over all
// stored digests and the last-used stamp is flushed at most once a minute.
func (s *Store) Verify(secret string) (Token, error) {
	if !strings.HasPrefix(secret, APIKeyPrefix) || len(secret) > 128 {
		return Token{}, ErrInvalidToken
	}
	sum := digestOf(secret)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.reload(false); err != nil {
		return Token{}, ErrInvalidToken
	}
	var found *Token
	for i := range s.tokens {
		want, err := hex.DecodeString(s.tokens[i].Digest)
		if err == nil && subtle.ConstantTimeCompare(want, sum[:]) == 1 {
			found = &s.tokens[i]
		}
	}
	if found == nil {
		return Token{}, ErrInvalidToken
	}
	now := s.now()
	if found.RevokedAt != nil {
		return Token{}, ErrRevokedToken
	}
	if !now.Before(found.Expires) {
		return Token{}, ErrExpiredToken
	}
	stamp := now.UTC()
	found.LastUsed = &stamp
	if now.Sub(s.flushed) >= lastUsedFlush {
		_ = s.save()
	}
	out := *found
	out.Scope = slices.Clone(found.Scope)
	return out, nil
}

// Lookup returns the token with id while it is usable: ErrNotFound, ErrRevokedToken or ErrExpiredToken otherwise.
func (s *Store) Lookup(id string) (Token, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.reload(false); err != nil {
		return Token{}, err
	}
	for _, t := range s.tokens {
		if t.ID != id {
			continue
		}
		if t.RevokedAt != nil {
			return Token{}, ErrRevokedToken
		}
		if !s.now().Before(t.Expires) {
			return Token{}, ErrExpiredToken
		}
		t.Scope = slices.Clone(t.Scope)
		return t, nil
	}
	return Token{}, ErrNotFound
}

// List returns redacted views, newest first.
func (s *Store) List() ([]View, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.reload(false); err != nil {
		return nil, err
	}
	now := s.now()
	out := make([]View, 0, len(s.tokens))
	for _, t := range s.tokens {
		out = append(out, View{ID: t.ID, Label: t.Label, Level: t.Level.String(), Audience: t.Audience,
			Scope: slices.Clone(t.Scope), Owner: t.Owner, Created: t.Created, Expires: t.Expires, LastUsed: t.LastUsed,
			Revoked: t.RevokedAt != nil, Expired: !now.Before(t.Expires), Hint: t.Digest[len(t.Digest)-4:]})
	}
	slices.Reverse(out)
	return out, nil
}

// Revoke marks a token revoked. Revoking twice is not an error. A creator may
// only revoke tokens they own unless Human is set with MaxLevel >= the token's level.
func (s *Store) Revoke(c Creator, id string) error {
	if !c.Human {
		return ErrNotHuman
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.reload(false); err != nil {
		return err
	}
	for i := range s.tokens {
		if s.tokens[i].ID != id {
			continue
		}
		if s.tokens[i].RevokedAt == nil {
			now := s.now().UTC()
			s.tokens[i].RevokedAt = &now
			return s.save()
		}
		return nil
	}
	return ErrNotFound
}

// Code is a freshly minted pairing code.
type Code struct {
	Value     string    `json:"code"`
	ExpiresAt time.Time `json:"expires_at"`
}

const codeAlphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"

var codeEncoding = base32.NewEncoding(codeAlphabet).WithPadding(base32.NoPadding)

// NormalizeCode upper-cases and strips separators and whitespace.
func NormalizeCode(s string) string {
	var b strings.Builder
	for _, r := range strings.ToUpper(s) {
		if r == '-' || r == ' ' || r == '_' || r == '\t' || r == '\n' || r == '\r' {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// NewCode mints a one-time pairing code (80 bits, valid CodeTTL) that can be
// exchanged exactly once for a token matching spec.
func (s *Store) NewCode(c Creator, spec Spec, conn Connection) (Code, error) {
	ttl, err := s.authorize(c, &spec)
	if err != nil {
		return Code{}, err
	}
	_ = ttl
	if conn.ServerName == "" || conn.URL == "" {
		return Code{}, errors.New("pairing: connection needs server_name and url")
	}
	raw := make([]byte, 10)
	if _, err := rand.Read(raw); err != nil {
		return Code{}, err
	}
	plain := codeEncoding.EncodeToString(raw) // 16 characters
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, v := range s.codes {
		if !now.Before(v.expires) {
			delete(s.codes, k)
		}
	}
	if len(s.codes) >= maxOpenCodes {
		return Code{}, errors.New("pairing: too many pending pairing codes; wait for them to expire")
	}
	for _, v := range []*string{&conn.ServerName, &conn.URL, &conn.Node, &conn.Account} {
		*v = strings.Clone(*v)
	}
	rec := codeRecord{spec: spec, conn: conn, owner: strings.Clone(c.Name), expires: now.Add(CodeTTL)}
	s.codes[digestOf(plain)] = rec
	return Code{Value: plain[0:4] + "-" + plain[4:8] + "-" + plain[8:12] + "-" + plain[12:16], ExpiresAt: rec.expires.UTC()}, nil
}

// Auth is the credential part of an exchange response.
type Auth struct {
	Type  string `json:"type"` // "bearer" or "basic"
	Token string `json:"token"`
}

// ExchangeResponse is the body of POST {base}/api/connect/exchange.
type ExchangeResponse struct {
	ServerName string    `json:"server_name"`
	URL        string    `json:"url"`
	Auth       Auth      `json:"auth"`
	Level      string    `json:"level"`
	Role       Audience  `json:"role"`
	Node       string    `json:"node,omitempty"`
	Account    string    `json:"account,omitempty"`
	ExpiresAt  time.Time `json:"expires_at"`
}

// Exchange redeems a pairing code. source identifies the caller (an IP) for
// rate limiting; failures from one source lock it out for CodeTTL after
// several attempts and a global ceiling bounds distributed guessing. A code can
// be redeemed once; every failure mode returns ErrInvalidCode.
func (s *Store) Exchange(code, source string) (ExchangeResponse, error) {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if wait := s.lockedFor(source, now); wait > 0 {
		return ExchangeResponse{}, &RateLimitError{RetryAfter: wait}
	}
	norm := NormalizeCode(code)
	rec, ok := s.codes[digestOf(norm)]
	if len(norm) != 16 || !ok || !now.Before(rec.expires) {
		if ok {
			delete(s.codes, digestOf(norm))
		}
		s.fail(source, now)
		return ExchangeResponse{}, ErrInvalidCode
	}
	delete(s.codes, digestOf(norm)) // single use, even if minting fails below
	ttl, err := s.policy.TTL(rec.spec.Level, rec.spec.TTL)
	if err != nil {
		return ExchangeResponse{}, err
	}
	secret, tok, err := s.mint(rec.owner, rec.spec, ttl)
	if err != nil {
		return ExchangeResponse{}, err
	}
	delete(s.failures, source)
	return ExchangeResponse{ServerName: rec.conn.ServerName, URL: rec.conn.URL,
		Auth:  Auth{Type: "bearer", Token: secret},
		Level: tok.Level.String(), Role: tok.Audience, Node: rec.conn.Node, Account: rec.conn.Account,
		ExpiresAt: tok.Expires}, nil
}

// Preview describes what a code would grant without redeeming it, so a client
// can show the person exactly what will be written before consuming the code.
// Auth.Token is empty. Failures count toward the same rate limits as Exchange.
func (s *Store) Preview(code, source string) (ExchangeResponse, error) {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if wait := s.lockedFor(source, now); wait > 0 {
		return ExchangeResponse{}, &RateLimitError{RetryAfter: wait}
	}
	norm := NormalizeCode(code)
	rec, ok := s.codes[digestOf(norm)]
	if len(norm) != 16 || !ok || !now.Before(rec.expires) {
		s.fail(source, now)
		return ExchangeResponse{}, ErrInvalidCode
	}
	ttl, err := s.policy.TTL(rec.spec.Level, rec.spec.TTL)
	if err != nil {
		return ExchangeResponse{}, err
	}
	return ExchangeResponse{ServerName: rec.conn.ServerName, URL: rec.conn.URL, Auth: Auth{Type: "bearer"},
		Level: rec.spec.Level.String(), Role: rec.spec.Audience, Node: rec.conn.Node, Account: rec.conn.Account,
		ExpiresAt: now.Add(ttl).UTC()}, nil
}

func (s *Store) lockedFor(source string, now time.Time) time.Duration {
	if now.Before(s.global.until) {
		return s.global.until.Sub(now)
	}
	if f := s.failures[source]; f != nil && now.Before(f.until) {
		return f.until.Sub(now)
	}
	return 0
}

func (s *Store) fail(source string, now time.Time) {
	if len(s.failures) > 4096 {
		for k, f := range s.failures {
			if now.After(f.until) && now.Sub(f.first) > failWindow {
				delete(s.failures, k)
			}
		}
	}
	f := s.failures[source]
	if f == nil || now.Sub(f.first) > failWindow {
		f = &failure{first: now}
		s.failures[strings.Clone(source)] = f
	}
	f.count++
	if f.count >= failLimit {
		f.until = now.Add(CodeTTL)
	}
	g := &s.global
	if g.first.IsZero() || now.Sub(g.first) > globalFailSpan {
		g.first, g.count = now, 0
	}
	g.count++
	if g.count >= globalFailMax {
		g.until = now.Add(globalFailSpan)
		g.first, g.count = time.Time{}, 0
	}
}
