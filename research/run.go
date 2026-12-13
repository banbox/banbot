package research

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"

	_ "modernc.org/sqlite"
)

const runSchemaVersion = 3

var identifier = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,120}$`)
var timeframePattern = regexp.MustCompile(`^[1-9][0-9]{0,4}[smhdwMy]$`)
var reportPath = regexp.MustCompile(`^[a-f0-9]{10}(_[a-zA-Z0-9_-]+)?$`)

type Manifest struct {
	SchemaVersion int    `json:"schema_version"`
	RunID         string `json:"run_id"`
	SourceSHA     string `json:"source_sha256"`
	MarketSHA     string `json:"market_sha256_at_creation"`
	Version       string `json:"banbot_version"`
}

type Run struct {
	dir      string
	root     *os.Root
	Manifest Manifest
}

func OpenRun(dir string) (*Run, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	r := &Run{dir: dir, root: root}
	if err := r.readJSON("run.json", &r.Manifest); err != nil {
		root.Close()
		return nil, err
	}
	if r.Manifest.SchemaVersion == 2 {
		root.Close()
		return nil, errors.New("schema 2 research runs are unsupported here. Use the tools installed in this run's workspace to verify it")
	}
	if r.Manifest.SchemaVersion != runSchemaVersion {
		root.Close()
		return nil, fmt.Errorf("research commands require a schema %d run (found schema %d)", runSchemaVersion, r.Manifest.SchemaVersion)
	}
	if r.Manifest.RunID == "" {
		root.Close()
		return nil, fmt.Errorf("run.json requires a nonempty run_id")
	}
	return r, nil
}

func (r *Run) Close() error { return r.root.Close() }

func (r *Run) readJSON(name string, value any) error {
	raw, err := r.root.ReadFile(name)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, value); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

func (r *Run) saveJSON(name string, value any) error {
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return r.save(path.Clean(name), append(raw, '\n'))
}

func (r *Run) save(name string, raw []byte) error {
	tmp := path.Join(path.Dir(name), ".research-"+rand.Text())
	file, err := r.root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer r.root.Remove(tmp)
	_, writeErr := file.Write(raw)
	if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		return err
	}
	return r.root.Rename(tmp, name)
}

func (r *Run) digest(name string) (string, error) {
	info, err := r.root.Stat(name)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%s is not a regular file", name)
	}
	f, err := r.root.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	return digestReader(f)
}

func digestReader(f io.Reader) (string, error) {
	h := sha256.New()
	_, err := io.Copy(h, f)
	return fmt.Sprintf("%x", h.Sum(nil)), err
}

func digestBytes(raw []byte) string { return fmt.Sprintf("%x", sha256.Sum256(raw)) }

func (r *Run) mutate(ctx context.Context, fn func() error) error {
	// A SQLite transaction provides a process-scoped lock that is released on exit.
	// Store it outside the supplied run so an artifact cannot replace the lock database.
	cache, err := os.UserCacheDir()
	if err != nil {
		return err
	}
	cache = filepath.Join(cache, "banbot", "research-locks")
	if err := os.MkdirAll(cache, 0700); err != nil {
		return err
	}
	identity := r.dir
	if runtime.GOOS == "windows" {
		identity = strings.ToLower(identity)
	}
	file := filepath.Join(cache, digestBytes([]byte(identity))+".db")
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(file), RawQuery: "_txlock=immediate"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("acquire research run lock: %w", err)
	}
	defer tx.Rollback()
	return fn()
}

func BinaryName() string {
	if runtime.GOOS == "windows" {
		return "banbot.exe"
	}
	return "banbot"
}

var runningBinary = sync.OnceValues(func() (string, error) {
	executable, err := os.Executable()
	if err != nil {
		return "", err
	}
	if runtime.GOOS == "linux" {
		executable = "/proc/self/exe"
	}
	file, err := os.Open(executable)
	if err != nil {
		return "", err
	}
	defer file.Close()
	return digestReader(file)
})

// CaptureExecutable snapshots the process executable before a workspace build can replace it.
func CaptureExecutable() error {
	_, err := runningBinary()
	return err
}

func (r *Run) WorkspaceBinaryMatches() error {
	actual, err := runningBinary()
	if err != nil {
		return err
	}
	onDisk, err := r.digest("workspace/" + BinaryName())
	if err != nil {
		return err
	}
	if actual != onDisk {
		return fmt.Errorf("running executable differs from workspace/%s; restart MCP with the rebuilt workspace binary", BinaryName())
	}
	return nil
}
