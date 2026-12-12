// Package editor is the file side of the strategy workspace: the project root, the editor's text files with
// their revision digests, file operations, the file tree and strategy scaffolding. It confines every path to the
// strategy project or the data directory and keeps the private data directories out of reach. It knows nothing of
// HTTP; the Web servers adapt its errors.
package editor

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// Error is a failure with the HTTP status class it should be reported as.
type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string { return e.Message }

// HTTPStatus is the status the failure is reported with (the Web adapters classify errors by it).
func (e *Error) HTTPStatus() int { return e.Status }

// Project is the strategy project and data directory of one server. Operations that change the project take
// one lock, so concurrent file operations and scaffolds never interleave.
type Project struct {
	// StrategyDir is the configured strategy project directory; empty selects the working directory.
	StrategyDir func() string
	// DataDir is the data directory, empty when the server has none.
	DataDir func() string
	// Expand resolves a path that starts with $ or @ to the data directory.
	Expand func(path string) string
	// PrivateDirs are the names below the data directory that file operations never expose.
	PrivateDirs []string

	mu sync.Mutex
}

func (p *Project) dataDir() string {
	if p.DataDir == nil {
		return ""
	}
	return p.DataDir()
}

// RootDir is the strategy project directory: the configured one, else the working directory when it holds
// go.mod and main.go.
func (p *Project) RootDir() (string, error) {
	if p.StrategyDir != nil {
		if dir := p.StrategyDir(); dir != "" {
			return dir, nil
		}
	}
	workDir, err := os.Getwd()
	if workDir == "" || err != nil {
		execPath, err := os.Executable()
		if err != nil {
			return "", fmt.Errorf("get strategy root dir fail: %v", err)
		}
		workDir = filepath.Dir(execPath)
	}
	for _, name := range []string{"go.mod", "main.go"} {
		if _, err := os.Stat(filepath.Join(workDir, name)); err != nil && os.IsNotExist(err) {
			return "", ErrBadRoot
		}
	}
	return workDir, nil
}

// ParsePath resolves an editor path: a $ or @ prefix names the data directory, anything else is relative to the
// project root. The result stays inside its root and outside the private directories.
func (p *Project) ParsePath(curPath string) (string, error) {
	if curPath == "" {
		return "", nil
	}
	if strings.HasPrefix(curPath, "$") || strings.HasPrefix(curPath, "@") {
		if p.Expand != nil {
			curPath = p.Expand(curPath)
		}
		if dir := p.dataDir(); dir != "" && !PathWithin(curPath, filepath.Clean(dir)) {
			return "", fmt.Errorf("path escapes data dir: %q", curPath)
		}
	} else {
		baseDir, err := p.RootDir()
		if err != nil {
			return "", err
		}
		curPath = filepath.Join(baseDir, curPath)
		if !PathWithin(curPath, filepath.Clean(baseDir)) {
			return "", fmt.Errorf("path escapes root dir: %q", curPath)
		}
	}
	if p.InPrivateDir(curPath) {
		return "", fmt.Errorf("managed deployment files are private")
	}
	return curPath, nil
}

// PathWithin reports whether path is parent or lies below it.
func PathWithin(path, parent string) bool {
	rel, err := filepath.Rel(parent, path)
	if err != nil || rel == "." || rel == ".." {
		return err == nil && rel == "."
	}
	return !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

// Digest is the revision digest of a text file.
func Digest(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}
