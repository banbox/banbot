package gateway

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Node tokens and client tokens live in different files and carry different prefixes,
// so a credential of one kind never authenticates as the other.
const (
	NodeTokenPrefix   = "bbn_"
	ClientTokenPrefix = "bbc_"
	maxNodeTokenLife  = 366 * 24 * time.Hour
)

type nodeTokenRecord struct {
	Digest       string    `json:"sha256"`
	NodeID       string    `json:"node_id"`
	Accounts     []string  `json:"accounts"`
	Label        string    `json:"label,omitempty"`
	DashboardURL string    `json:"dashboard_url,omitempty"`
	IssuedAt     time.Time `json:"issued_at"`
	ExpiresAt    time.Time `json:"expires_at"`
}

type nodeTokenRegistry struct {
	Tokens  []nodeTokenRecord `json:"node_tokens"`
	Revoked []string          `json:"revoked_sha256"`
}

// nodeTokenStore reads the node token file on every use, so edits and revocations apply immediately.
type nodeTokenStore struct {
	path         string
	staticDigest map[[sha256.Size]byte]bool
}

func (s nodeTokenStore) read() (nodeTokenRegistry, error) {
	var reg nodeTokenRegistry
	// A missing file is an empty registry: nodes cannot register until a token is issued.
	if _, err := os.Stat(s.path); errors.Is(err, fs.ErrNotExist) {
		return nodeTokenRegistry{}, nil
	}
	if err := readJSONFile(s.path, &reg); err != nil {
		return nodeTokenRegistry{}, err
	}
	seen := make(map[string]bool)
	for _, entry := range reg.Tokens {
		life := entry.ExpiresAt.Sub(entry.IssuedAt)
		if !validDigest(entry.Digest) || seen[entry.Digest] || !ValidIdentity(entry.NodeID) || entry.IssuedAt.IsZero() ||
			life <= 0 || life > maxNodeTokenLife || len(entry.Accounts) == 0 || len(entry.Accounts) > 16 ||
			len(entry.Label) > maxLabelLength || entry.DashboardURL != "" && !validDashboardURL(entry.DashboardURL) {
			return nodeTokenRegistry{}, errors.New("invalid node token registry entry")
		}
		seen[entry.Digest] = true
		for _, account := range entry.Accounts {
			if !ValidIdentity(account) {
				return nodeTokenRegistry{}, errors.New("invalid node token registry account")
			}
		}
	}
	for _, digest := range reg.Revoked {
		if !validDigest(digest) {
			return nodeTokenRegistry{}, errors.New("invalid node token registry revocation")
		}
	}
	return reg, nil
}

func digestOf(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// lookup returns the live record of a digest, or false when it is unknown, revoked or expired.
func (s nodeTokenStore) lookup(digest string) (nodeTokenRecord, bool) {
	reg, err := s.read()
	if err != nil || slices.Contains(reg.Revoked, digest) {
		return nodeTokenRecord{}, false
	}
	now := time.Now()
	for _, entry := range reg.Tokens {
		if entry.Digest == digest && !now.Before(entry.IssuedAt) && now.Before(entry.ExpiresAt) {
			return entry, true
		}
	}
	return nodeTokenRecord{}, false
}

func (s nodeTokenStore) authenticate(raw string) (nodeTokenRecord, bool) {
	if !strings.HasPrefix(raw, NodeTokenPrefix) || !validSecret(raw) {
		return nodeTokenRecord{}, false
	}
	sum := sha256.Sum256([]byte(raw))
	if s.staticDigest[sum] {
		return nodeTokenRecord{}, false
	}
	return s.lookup(hex.EncodeToString(sum[:]))
}

func validDashboardURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || len(raw) > 256 ||
		u.Path != "" && u.Path != "/" {
		return false
	}
	ip, _ := netip.ParseAddr(u.Hostname())
	return u.Scheme == "https" || u.Scheme == "http" && (ip.IsLoopback() || u.Hostname() == "localhost")
}

func randomToken(prefix string) (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return prefix + base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

// IssueNodeToken creates a node token bound to one node ID and its accounts, stores only the digest and returns
// the secret once. The registry file is created when missing and replaced atomically.
func IssueNodeToken(path, nodeID, label, dashboardURL string, accounts []string, ttl time.Duration) (string, error) {
	if !ValidIdentity(nodeID) || len(accounts) == 0 || ttl <= 0 || ttl > maxNodeTokenLife || len(label) > maxLabelLength ||
		dashboardURL != "" && !validDashboardURL(dashboardURL) {
		return "", errors.New("invalid node token request")
	}
	for _, account := range accounts {
		if !ValidIdentity(account) {
			return "", errors.New("invalid node token request")
		}
	}
	token, err := randomToken(NodeTokenPrefix)
	if err != nil {
		return "", err
	}
	reg := nodeTokenRegistry{Tokens: []nodeTokenRecord{}, Revoked: []string{}}
	if _, statErr := os.Stat(path); statErr == nil {
		if reg, err = (nodeTokenStore{path: path}).read(); err != nil {
			return "", err
		}
	}
	now := time.Now().UTC().Truncate(time.Second)
	reg.Tokens = append(reg.Tokens, nodeTokenRecord{Digest: digestOf(token), NodeID: nodeID, Accounts: slices.Clone(accounts),
		Label: label, DashboardURL: dashboardURL, IssuedAt: now, ExpiresAt: now.Add(ttl)})
	if err := writeNodeRegistry(path, reg); err != nil {
		return "", err
	}
	return token, nil
}

// RevokeNodeTokens revokes every token of a node and returns how many records were affected.
func RevokeNodeTokens(path, nodeID string) (int, error) {
	reg, err := (nodeTokenStore{path: path}).read()
	if err != nil {
		return 0, err
	}
	count := 0
	for _, entry := range reg.Tokens {
		if entry.NodeID == nodeID && !slices.Contains(reg.Revoked, entry.Digest) {
			reg.Revoked = append(reg.Revoked, entry.Digest)
			count++
		}
	}
	if count == 0 {
		return 0, nil
	}
	return count, writeNodeRegistry(path, reg)
}

func writeNodeRegistry(path string, reg nodeTokenRegistry) error {
	raw, err := json.MarshalIndent(reg, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".node-tokens-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
