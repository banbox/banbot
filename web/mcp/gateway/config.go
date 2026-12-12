// Package gateway serves account-scoped live reads from configured robot nodes.
package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/banbox/banbot/web/mcp/pairing"
)

const (
	NodeReadPath        = "/api/mcp/gateway-read"
	SubjectHeader       = "X-Gateway-Subject"
	AccountHeader       = "X-Account"
	AuthorizeOnlyHeader = "X-Gateway-Authorize-Only"
	DeadlineHeader      = "X-Gateway-Deadline"
)

type ReadRequest struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

type settings struct {
	Listen             string         `json:"listen"`
	BehindTrustedProxy bool           `json:"behind_trusted_proxy"`
	Audience           string         `json:"audience"`
	TokenFile          string         `json:"token_file"`
	NodeTokenFile      string         `json:"node_token_file"`
	MaxTokenHours      int            `json:"max_token_hours"`
	PairingFile        string         `json:"pairing_file"`
	PublicURL          string         `json:"public_url"`
	AdminTokenEnv      string         `json:"admin_token_env"`
	AdminTokenFile     string         `json:"admin_token_file"`
	Nodes              []nodeSettings `json:"nodes"`
}

type nodeSettings struct {
	ID             string `json:"id"`
	Label          string `json:"label"`
	URL            string `json:"url"`
	TokenEnv       string `json:"token_env"`
	TokenFile      string `json:"token_file"`
	TimeoutMS      int    `json:"timeout_ms"`
	MaxConcurrency int    `json:"max_concurrency"`
	MaxPageSize    int    `json:"max_page_size"`
	CacheTTLMS     *int   `json:"cache_ttl_ms"`
}

func Load(path string) (*Gateway, error) {
	var cfg settings
	if err := readJSONFile(path, &cfg); err != nil {
		return nil, errors.New("cannot read gateway configuration")
	}
	if cfg.Listen == "" {
		cfg.Listen = "127.0.0.1:8010"
	}
	host, _, err := net.SplitHostPort(cfg.Listen)
	if err != nil {
		return nil, errors.New("invalid gateway listen address")
	}
	ip, _ := netip.ParseAddr(host)
	if !cfg.BehindTrustedProxy && !ip.Unmap().IsLoopback() {
		return nil, errors.New("gateway listen address must be a numeric loopback address unless behind_trusted_proxy is enabled")
	}
	if !ValidIdentity(cfg.Audience) || cfg.TokenFile == "" || len(cfg.Nodes) > 32 || len(cfg.Nodes) < 1 && cfg.NodeTokenFile == "" {
		return nil, errors.New("gateway requires an audience, token file and either 1 to 32 nodes or a node token file")
	}
	lifetime := defaultTokenLifetime
	if cfg.MaxTokenHours != 0 {
		lifetime = time.Duration(cfg.MaxTokenHours) * time.Hour
		if cfg.MaxTokenHours < 1 || lifetime > maxTokenLifetimeCap {
			return nil, errors.New("max_token_hours must be between 1 and 720")
		}
	}
	g := &Gateway{listen: cfg.Listen, nodes: make(map[string]*node), links: make(map[string]*link), memo: make(map[string]nodeMemo), contract: NewContract(),
		auth: tokenStore{contract: NewContract(), path: cfg.TokenFile, audience: cfg.Audience, maxLifetime: lifetime, nodeSecrets: make(map[[sha256.Size]byte]bool)}}
	endpoints := make(map[string]bool)
	for i, item := range cfg.Nodes {
		n, err := loadNode(item)
		if err != nil {
			return nil, fmt.Errorf("node %d: %w", i+1, err)
		}
		digest := sha256.Sum256([]byte(n.secret))
		if g.nodes[n.id] != nil || endpoints[n.endpoint] || g.auth.nodeSecrets[digest] {
			return nil, errors.New("nodes must have distinct IDs, URLs and credentials")
		}
		g.nodes[n.id] = n
		endpoints[n.endpoint] = true
		g.auth.nodeSecrets[digest] = true
	}
	if _, err := g.auth.read(); err != nil {
		return nil, errors.New("cannot read gateway token registry")
	}
	if cfg.NodeTokenFile != "" {
		if cfg.NodeTokenFile == cfg.TokenFile {
			return nil, errors.New("node and client tokens must use different files")
		}
		store := &nodeTokenStore{path: cfg.NodeTokenFile, staticDigest: g.auth.nodeSecrets}
		reg, err := store.read()
		if err != nil {
			return nil, errors.New("cannot read gateway node token registry")
		}
		for _, entry := range reg.Tokens {
			if g.nodes[entry.NodeID] != nil {
				return nil, errors.New("registered node IDs must differ from configured node IDs")
			}
		}
		g.nodeAuth = store
	}
	g.proxied = cfg.BehindTrustedProxy
	g.ping, g.offline, g.recheck = PingInterval, OfflineAfter, recheckPeriod
	if cfg.PairingFile != "" {
		if cfg.PairingFile == cfg.TokenFile || cfg.PairingFile == cfg.NodeTokenFile {
			return nil, errors.New("pairing tokens need their own file")
		}
		base, err := pairing.ValidBaseURL(cfg.PublicURL)
		if err != nil {
			return nil, errors.New("pairing requires a public_url origin")
		}
		g.public = base
		policy := pairing.DefaultPolicy()
		policy.ReadTTL, policy.MaxRead = min(policy.ReadTTL, lifetime), lifetime
		policy.OperateTTL, policy.MaxOperate = min(policy.OperateTTL, lifetime), min(policy.MaxOperate, lifetime)
		policy.TradeTTL, policy.MaxTrade = min(policy.TradeTTL, lifetime), min(policy.MaxTrade, lifetime)
		if g.pairing, err = pairing.OpenStore(cfg.PairingFile, policy); err != nil {
			return nil, errors.New("cannot open gateway pairing token file")
		}
		admin, err := ReadSecret(cfg.AdminTokenEnv, cfg.AdminTokenFile)
		if err != nil {
			return nil, errors.New("pairing requires an admin token (admin_token_env or admin_token_file)")
		}
		g.adminDigest = sha256.Sum256([]byte(admin))
		if g.nodeAuth != nil && g.nodeAuth.staticDigest[g.adminDigest] || g.auth.nodeSecrets[g.adminDigest] {
			return nil, errors.New("admin token must differ from node credentials")
		}
	}
	return g, nil
}

func loadNode(cfg nodeSettings) (*node, error) {
	if !ValidIdentity(cfg.ID) {
		return nil, errors.New("invalid node ID")
	}
	endpoint, err := nodeURL(cfg.URL)
	if err != nil {
		return nil, err
	}
	secret, err := ReadSecret(cfg.TokenEnv, cfg.TokenFile)
	if err != nil {
		return nil, err
	}
	if cfg.TimeoutMS == 0 {
		cfg.TimeoutMS = 3000
	}
	if cfg.MaxConcurrency == 0 {
		cfg.MaxConcurrency = 4
	}
	if cfg.MaxPageSize == 0 {
		cfg.MaxPageSize = 100
	}
	ttl := 2000
	if cfg.CacheTTLMS != nil {
		ttl = *cfg.CacheTTLMS
	}
	if cfg.TimeoutMS < 1 || cfg.TimeoutMS > 15000 || cfg.MaxConcurrency < 1 || cfg.MaxConcurrency > 16 ||
		cfg.MaxPageSize < 1 || cfg.MaxPageSize > 200 || ttl < 0 || ttl > 30000 {
		return nil, errors.New("node timeout, concurrency, page size or cache TTL is out of range")
	}
	return &node{
		id: cfg.ID, label: cleanLabel(cfg.Label), endpoint: endpoint, secret: secret, timeout: time.Duration(cfg.TimeoutMS) * time.Millisecond,
		slots: make(chan struct{}, cfg.MaxConcurrency), pageSize: cfg.MaxPageSize, ttl: time.Duration(ttl) * time.Millisecond,
		client: nodeClient(cfg.MaxConcurrency), cache: make(map[cacheKey]snapshot),
	}, nil
}

func nodeURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err == nil && u.Hostname() != "" && u.User == nil && u.RawQuery == "" && !u.ForceQuery &&
		u.Fragment == "" && !strings.Contains(raw, "#") && u.RawPath == "" && (u.Path == "" || u.Path == "/") {
		ip, _ := netip.ParseAddr(u.Hostname())
		if u.Scheme == "https" || u.Scheme == "http" && ip.IsLoopback() {
			u.Path = NodeReadPath
			return u.String(), nil
		}
	}
	return "", errors.New("node URL must be an HTTPS origin or a loopback HTTP origin")
}

func ReadSecret(env, file string) (string, error) {
	if (env == "") == (file == "") {
		return "", errors.New("specify exactly one node token environment variable or file")
	}
	value := os.Getenv(env)
	if file != "" {
		raw, err := readFile(file, 512)
		if err != nil {
			return "", errors.New("cannot read node token file")
		}
		value = string(raw)
	}
	value = strings.TrimSpace(value)
	if !validSecret(value) {
		return "", errors.New("node token must contain 32 to 256 base64url characters")
	}
	return value, nil
}

func validSecret(s string) bool { return len(s) >= 32 && len(s) <= 256 && validText(s, false) }

func ValidIdentity(s string) bool {
	return s != "" && s != "." && s != ".." && len(s) <= 128 && validText(s, true)
}

func validText(s string, dot bool) bool {
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || dot && c == '.') {
			return false
		}
	}
	return true
}

func readFile(path string, limit int64) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errors.New("expected a bounded regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(raw)) > limit {
		return nil, errors.New("could not read bounded file")
	}
	return raw, nil
}

func readJSONFile(path string, dest any) error {
	raw, err := readFile(path, 128<<10)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dest); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("expected one JSON document")
	}
	return nil
}
