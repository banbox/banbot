package dev

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

var setupDigestKey = func() [32]byte {
	var key [32]byte
	rand.Read(key[:])
	return key
}()

func setupDigest(parts ...[]byte) string {
	hash := hmac.New(sha256.New, setupDigestKey[:])
	for _, part := range parts {
		fmt.Fprintf(hash, "%d:", len(part))
		hash.Write(part)
	}
	return hex.EncodeToString(hash.Sum(nil))
}

// Setup endpoints only read or update regular configuration files under the
// configured data directory. A symlink can change the writer's target.
func (s *DevServer) setupPath(file string) (string, error) {
	dir := s.DataDir()
	if dir == "" {
		return "", errors.New("Data directory is unavailable")
	}
	var name string
	switch file {
	case "base":
		name = "config.yml"
	case "local":
		name = "config.local.yml"
	default:
		return "", errors.New("Unknown configuration file")
	}
	path := filepath.Join(dir, name)
	info, err := os.Lstat(path)
	if err != nil && !os.IsNotExist(err) || err == nil && !info.Mode().IsRegular() {
		return "", errors.New("Configuration file must be a regular file in the data directory")
	}
	return path, nil
}
