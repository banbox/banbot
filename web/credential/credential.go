// Package credential generates strong credentials (access keys, bcrypt hashes, JWT secrets)
// for the Dashboard / API server. It only depends on the standard library and x/crypto.
package credential

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

// BcryptCost is the cost used by HashPassword.
const BcryptCost = 12

// AccessKeyPrefix prefixes keys returned by GenerateAccessKey.
const AccessKeyPrefix = "bbk_"

func randomB64(n int) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		// crypto/rand failing means the OS entropy source is broken; never fall back to a weak key.
		panic(fmt.Sprintf("credential: crypto/rand failed: %v", err))
	}
	return base64.RawURLEncoding.EncodeToString(buf)
}

// GenerateAccessKey returns a "bbk_" prefixed base64url key with 256 bits of entropy.
func GenerateAccessKey() string {
	return AccessKeyPrefix + randomB64(32)
}

// HashPassword returns the bcrypt hash (cost 12) of plain. bcrypt only uses the first 72 bytes,
// so longer inputs are rejected instead of being silently truncated.
func HashPassword(plain string) (string, error) {
	if plain == "" {
		return "", fmt.Errorf("password must not be empty")
	}
	if len(plain) > 72 {
		return "", fmt.Errorf("password must be at most 72 bytes")
	}
	h, err := bcrypt.GenerateFromPassword([]byte(plain), BcryptCost)
	if err != nil {
		return "", err
	}
	return string(h), nil
}

// MinPasswordLen is the shortest plaintext password that is not weak.
const MinPasswordLen = 12

// templatePassword is the login password the configuration template used to ship.
const templatePassword = "123"

// The reasons of WeakPassword that anyone can guess without knowing anything about the robot.
const (
	PasswordIsEmpty    = "is empty"
	PasswordIsTemplate = "is the old template password " + templatePassword
)

// GeneratePassword returns a random login password with 144 bits of entropy (24 characters).
func GeneratePassword() string {
	return randomB64(18)
}

// WeakPassword says why the login password of user is weak, or "" when it is not found to be. hash (bcrypt)
// wins over plain, as at login; a hash hides the length, so it is only tried against the template password, the
// empty string and the user name.
func WeakPassword(user, plain, hash string) string {
	is := func(candidate string) bool {
		if hash != "" {
			return bcrypt.CompareHashAndPassword([]byte(hash), []byte(candidate)) == nil
		}
		return plain == candidate
	}
	switch {
	case is(""):
		return PasswordIsEmpty
	case is(templatePassword):
		return PasswordIsTemplate
	case is(user) || hash == "" && strings.EqualFold(plain, user):
		return "equals the user name"
	case hash == "" && len(plain) < MinPasswordLen:
		return fmt.Sprintf("is shorter than %d characters", MinPasswordLen)
	}
	return ""
}

// GenerateJWTSecret returns a base64url secret with 384 bits of entropy (64 characters).
func GenerateJWTSecret() string {
	return randomB64(48)
}
