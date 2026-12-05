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

const maxTokenLifetime = time.Hour

type tokenRecord struct {
	Digest    string              `json:"sha256"`
	Subject   string              `json:"subject"`
	Audience  string              `json:"audience"`
	IssuedAt  time.Time           `json:"issued_at"`
	ExpiresAt time.Time           `json:"expires_at"`
	Grants    map[string][]string `json:"grants"`
}

type tokenRegistry struct {
	Tokens  []tokenRecord `json:"tokens"`
	Revoked []string      `json:"revoked_sha256"`
}

type tokenStore struct {
	path, audience string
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
			entry.IssuedAt.IsZero() || lifetime <= 0 || lifetime > maxTokenLifetime || len(entry.Grants) == 0 {
			return tokenRegistry{}, errors.New("invalid token registry entry")
		}
		seen[entry.Digest] = true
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

func validDigest(s string) bool {
	_, err := hex.DecodeString(s)
	return err == nil && len(s) == 2*sha256.Size && s == strings.ToLower(s)
}

func (t tokenStore) authenticate(r *http.Request) (tokenRecord, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return tokenRecord{}, false
	}
	scheme, raw, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || !validSecret(raw) {
		return tokenRecord{}, false
	}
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
