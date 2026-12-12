package gateway

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"
)

// Client token lifetime is bounded by the gateway's max_token_hours setting.
const (
	defaultTokenLifetime = 24 * time.Hour
	maxTokenLifetimeCap  = 30 * 24 * time.Hour
)

type tokenRecord struct {
	Digest    string              `json:"sha256"`
	Subject   string              `json:"subject"`
	Audience  string              `json:"audience"`
	IssuedAt  time.Time           `json:"issued_at"`
	ExpiresAt time.Time           `json:"expires_at"`
	Grants    map[string][]string `json:"grants"`
	// WriteActions optionally lets the token request approvals on a node: node to approval-request tool names.
	WriteActions map[string][]string `json:"write_actions,omitempty"`
}

type tokenRegistry struct {
	Tokens  []tokenRecord `json:"tokens"`
	Revoked []string      `json:"revoked_sha256"`
}

type tokenStore struct {
	contract       Contract
	path, audience string
	maxLifetime    time.Duration
	nodeSecrets    map[[sha256.Size]byte]bool
}

func (t tokenStore) read() (tokenRegistry, error) {
	var store tokenRegistry
	if err := readJSONFile(t.path, &store); err != nil {
		return tokenRegistry{}, err
	}
	seen := make(map[string]bool)
	for _, entry := range store.Tokens {
		lifetime := entry.ExpiresAt.Sub(entry.IssuedAt)
		if !validDigest(entry.Digest) || seen[entry.Digest] || !ValidIdentity(entry.Subject) || !ValidIdentity(entry.Audience) ||
			entry.IssuedAt.IsZero() || lifetime <= 0 || lifetime > t.lifetimeCap() || len(entry.Grants) == 0 {
			return tokenRegistry{}, errors.New("invalid token registry entry")
		}
		seen[entry.Digest] = true
		for nodeID, actions := range entry.WriteActions {
			if _, granted := entry.Grants[nodeID]; !granted || len(actions) == 0 {
				return tokenRegistry{}, errors.New("invalid token registry write grant")
			}
			for _, action := range actions {
				if !t.contract.IsWriteAction(action) {
					return tokenRegistry{}, errors.New("invalid token registry write action")
				}
			}
		}
		for nodeID, accounts := range entry.Grants {
			if !ValidIdentity(nodeID) || len(accounts) == 0 {
				return tokenRegistry{}, errors.New("invalid token registry grant")
			}
			for _, account := range accounts {
				if !ValidIdentity(account) {
					return tokenRegistry{}, errors.New("invalid token registry account")
				}
			}
		}
	}
	for _, digest := range store.Revoked {
		if !validDigest(digest) {
			return tokenRegistry{}, errors.New("invalid token registry revocation")
		}
	}
	return store, nil
}

func (t tokenStore) lifetimeCap() time.Duration {
	if t.maxLifetime > 0 {
		return t.maxLifetime
	}
	return defaultTokenLifetime
}

func validDigest(s string) bool {
	_, err := hex.DecodeString(s)
	return err == nil && len(s) == 2*sha256.Size && s == strings.ToLower(s)
}

func bearerToken(r *http.Request) (string, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	scheme, raw, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || !validSecret(raw) || strings.HasPrefix(raw, NodeTokenPrefix) {
		return "", false
	}
	return raw, true
}

func (t tokenStore) authenticate(r *http.Request) (tokenRecord, bool) {
	raw, ok := bearerToken(r)
	if !ok {
		return tokenRecord{}, false
	}
	return t.authenticateSecret(raw)
}

func (t tokenStore) authenticateSecret(raw string) (tokenRecord, bool) {
	sum := sha256.Sum256([]byte(raw))
	if t.nodeSecrets[sum] {
		return tokenRecord{}, false
	}
	digest := hex.EncodeToString(sum[:])
	store, err := t.read()
	if err != nil || slices.Contains(store.Revoked, digest) {
		return tokenRecord{}, false
	}
	now := time.Now()
	for _, token := range store.Tokens {
		if token.Digest == digest && token.Audience == t.audience && !now.Before(token.IssuedAt) && now.Before(token.ExpiresAt) {
			return token, true
		}
	}
	return tokenRecord{}, false
}
