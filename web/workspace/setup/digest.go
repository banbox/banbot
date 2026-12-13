package setup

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

var digestKey = func() [32]byte {
	var key [32]byte
	rand.Read(key[:])
	return key
}()

// Digest is the keyed hash of parts; a client sends it back to prove it edits the version it read.
func Digest(parts ...[]byte) string {
	hash := hmac.New(sha256.New, digestKey[:])
	for _, part := range parts {
		fmt.Fprintf(hash, "%d:", len(part))
		hash.Write(part)
	}
	return hex.EncodeToString(hash.Sum(nil))
}

// path resolves one of the two configuration files. Setup only reads or updates regular files under the
// configured data directory: a symlink could redirect the writer.
func (s *Service) path(file string) (string, error) {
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
