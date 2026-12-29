// Package pkg builds live deployment packages: a zip with the cross-compiled binary (current strategies),
// the generated live configuration and start scripts. Builds run in the background. The package and the
// disk keep a bcrypt hash of the access key only; the plaintext stays in memory for Resume until the browser
// releases it (key copied or dialog closed), so that a reload does not lose it. The package
// has no HTTP or MCP knowledge: web/dev adapts Service to the routes and tools.
package pkg

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/pkg/childenv"
	"github.com/banbox/banbot/web/workspace/fail"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"go.uber.org/zap"
	"golang.org/x/crypto/bcrypt"
)

const (
	// DirName is the private package directory under the data directory.
	DirName             = "deploy-packages"
	packageTTL          = 24 * time.Hour
	packageBuildTimeout = 10 * time.Minute
	packageBcryptCost   = 12
	packageKeyPrefix    = "bbk_"
	packageCodePrefix   = "banbot-connect:v1:"
	packageDefaultPort  = 8000
	packageDefaultUser  = "bot"
	packageDefaultRole  = "trade"
	packageTaskLimit    = 64
)

var (
	packageIDPattern   = regexp.MustCompile(`^[a-z0-9]{26}$`)
	packageUserPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,31}$`)
	packageHostLabel   = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`)
	packageKeyPattern  = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,256}$`)
)

// Outcome is how a build ended, as recorded in the task center.
type Outcome int

const (
	Done Outcome = iota
	Failed
	Cancelled
)

type Turnstile struct {
	SiteKey   string `json:"site_key" validate:"max=256"`
	SecretKey string `json:"secret_key,omitempty" validate:"max=256"`
}

type Request struct {
	OS             string     `json:"os"`
	Arch           string     `json:"arch"`
	ServerHost     string     `json:"server_host"`
	Port           int        `json:"port"`
	Username       string     `json:"username"`
	Role           string     `json:"role"`
	IncludeSecrets bool       `json:"include_secrets"`
	Turnstile      *Turnstile `json:"turnstile"`
	// Captcha selects the login captcha: "pow" (built-in, default), "turnstile" or "none".
	Captcha string `json:"captcha"`
}

type Access struct {
	Username       string `json:"username"`
	Key            string `json:"key"`
	AddressHint    string `json:"address_hint"`
	ConnectionCode string `json:"connection_code"`
}

type Status struct {
	State       string  `json:"state"`
	Progress    float64 `json:"progress"`
	Message     string  `json:"message"`
	Error       string  `json:"error,omitempty"`
	FileName    string  `json:"file_name,omitempty"`
	Size        int64   `json:"size,omitempty"`
	DownloadURL string  `json:"download_url,omitempty"`
}

type task struct {
	id      string
	created time.Time
	cancel  context.CancelFunc
	path    string // absolute zip path, set only when ready
	status  Status
	// access is the plaintext credentials, kept in memory only until Release; dismissed hides the task from Resume.
	access    *Access
	dismissed bool
}

// BuildFunc compiles the current project for the target platform into out and returns the (possibly
// truncated) compiler output.
type BuildFunc func(ctx context.Context, goos, goarch, out string) (string, error)

// Journal records a build in the task center.
type Journal interface {
	// Start registers a running build and returns its task id, 0 when it cannot be recorded.
	Start(ctx context.Context, req Request, fileName string) int64
	// Finish records the end of build id; message is the failure text.
	Finish(id int64, req Request, fileName string, outcome Outcome, message string)
}

// Deps are the process facts a package build needs.
type Deps struct {
	// DataDir is the workspace data directory; packages live in its deploy-packages subdirectory.
	DataDir func() string
	// MergedConfig returns the merged workspace configuration YAML.
	MergedConfig func() (string, error)
	// BeginBuild admits one build at a time, shared with the strategy compile; FinishBuild releases it and
	// Broadcast tells the UI the build state changed.
	BeginBuild  func() bool
	FinishBuild func()
	Broadcast   func()
	// Context bounds the lifetime of the builds; nil means background.
	Context func() context.Context
	Journal Journal
	Logger  func() *zap.Logger
}

// Service builds packages in the background and tracks their tasks. The zero Service needs Deps before use.
type Service struct {
	Deps
	mu    sync.Mutex
	tasks map[string]*task
	// Build compiles the binary; nil uses go build. Tests replace it.
	Build BuildFunc
	// Now is the clock; nil uses time.Now.
	Now func() time.Time
	// running counts build goroutines that have not fully returned (work directory removal and task-center
	// writes happen after the task status turns terminal); Wait on it before removing the data directory.
	running sync.WaitGroup
}

// Wait blocks until every build goroutine returned.
func (p *Service) Wait() { p.running.Wait() }

func (p *Service) clock() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

func (p *Service) setStatus(t *task, update func(*Status)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	update(&t.status)
}

func (p *Service) get(id string) (Status, string, bool) {
	if !packageIDPattern.MatchString(id) {
		return Status{}, "", false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	t := p.tasks[id]
	if t == nil {
		return Status{}, "", false
	}
	return t.status, t.path, true
}

func (p *Service) add(t *task) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.tasks == nil {
		p.tasks = make(map[string]*task)
	}
	if len(p.tasks) >= packageTaskLimit {
		for id, old := range p.tasks {
			if old.status.State != "building" && p.clock().Sub(old.created) > packageTTL {
				delete(p.tasks, id)
			}
		}
	}
	p.tasks[t.id] = t
}

func (p *Service) dir() string {
	if p.DataDir == nil {
		return ""
	}
	dir := p.DataDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, DirName)
}

// Clean removes package files and work directories older than 24h and forgets the matching finished tasks.
func (p *Service) Clean() {
	dir := p.dir()
	if dir == "" {
		return
	}
	now := p.clock()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil || now.Sub(info.ModTime()) < packageTTL {
			continue
		}
		_ = os.RemoveAll(filepath.Join(dir, entry.Name()))
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, t := range p.tasks {
		if t.status.State != "building" && now.Sub(t.created) >= packageTTL {
			delete(p.tasks, id)
		}
	}
}

func packageHostValid(host string) bool {
	if host == "" {
		return true
	}
	if len(host) > 253 {
		return false
	}
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		ip := net.ParseIP(host[1 : len(host)-1])
		return ip != nil && ip.To4() == nil
	}
	if ip := net.ParseIP(host); ip != nil {
		return true
	}
	for _, label := range strings.Split(host, ".") {
		if !packageHostLabel.MatchString(label) {
			return false
		}
	}
	return true
}

// Normalize validates the request and fills its defaults.
func (req *Request) Normalize() error {
	req.OS, req.Arch = strings.ToLower(strings.TrimSpace(req.OS)), strings.ToLower(strings.TrimSpace(req.Arch))
	if req.OS != "linux" && req.OS != "windows" {
		return fail.New(400, "os must be linux or windows")
	}
	if req.Arch != "amd64" && req.Arch != "arm64" {
		return fail.New(400, "arch must be amd64 or arm64")
	}
	if req.Port == 0 {
		req.Port = packageDefaultPort
	}
	if req.Port < 1 || req.Port > 65535 {
		return fail.New(400, "port must be between 1 and 65535")
	}
	req.ServerHost = strings.TrimSpace(req.ServerHost)
	if ip := net.ParseIP(req.ServerHost); ip != nil && ip.To4() == nil {
		req.ServerHost = "[" + req.ServerHost + "]"
	}
	if !packageHostValid(req.ServerHost) {
		return fail.New(400, "server_host must be a bare domain name or IP address without scheme, port or path")
	}
	if req.Username == "" {
		req.Username = packageDefaultUser
	}
	if !packageUserPattern.MatchString(req.Username) {
		return fail.New(400, "username may contain letters, digits, '_', '.', '-' (1-32 characters, starting with a letter or digit)")
	}
	switch req.Role {
	case "":
		req.Role = packageDefaultRole
	case "read", "trade", "admin":
	default:
		return fail.New(400, "role must be read, trade or admin")
	}
	if t := req.Turnstile; t != nil {
		t.SiteKey, t.SecretKey = strings.TrimSpace(t.SiteKey), strings.TrimSpace(t.SecretKey)
		if t.SiteKey == "" && t.SecretKey == "" {
			req.Turnstile = nil
		} else if t.SiteKey == "" {
			return fail.New(400, "turnstile.site_key is required when turnstile is configured")
		} else if !packageKeyPattern.MatchString(t.SiteKey) || (t.SecretKey != "" && !packageKeyPattern.MatchString(t.SecretKey)) {
			return fail.New(400, "turnstile keys contain unsupported characters")
		}
	}
	req.Captcha = strings.ToLower(strings.TrimSpace(req.Captcha))
	switch req.Captcha {
	case "":
		if req.Turnstile != nil {
			req.Captcha = "turnstile"
		} else {
			req.Captcha = "pow"
		}
	case "pow":
		if req.Turnstile != nil {
			return fail.New(400, "captcha=pow cannot be combined with turnstile parameters")
		}
	case "turnstile":
		if req.Turnstile == nil {
			return fail.New(400, "captcha=turnstile requires turnstile.site_key")
		}
	case "none":
		req.Turnstile = nil
	default:
		return fail.New(400, "captcha must be pow, turnstile or none")
	}
	return nil
}

func packageAddress(host string, port int) string {
	if host == "" {
		return ""
	}
	return "http://" + net.JoinHostPort(strings.Trim(host, "[]"), strconv.Itoa(port))
}

func packageConnectionCode(user, key, address string) (string, error) {
	raw, err := json.Marshal(struct {
		U string `json:"u"`
		K string `json:"k"`
		H string `json:"h,omitempty"`
	}{user, key, address})
	if err != nil {
		return "", err
	}
	return packageCodePrefix + base64.RawURLEncoding.EncodeToString(raw), nil
}

func randomToken(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

// newPackageKey returns a 256-bit access key and its bcrypt hash.
func newPackageKey() (key, hash string, err error) {
	token, err := randomToken(32)
	if err != nil {
		return "", "", err
	}
	key = packageKeyPrefix + token
	raw, err := bcrypt.GenerateFromPassword([]byte(key), packageBcryptCost)
	if err != nil {
		return "", "", err
	}
	return key, string(raw), nil
}

// CreateOut is the reply of a started build: the task to poll and the one-time access credentials.
type CreateOut struct {
	TaskID string `json:"task_id"`
	Access Access `json:"access"`
}

// Create starts a background package build for req (already normalized).
func (p *Service) Create(req Request) (CreateOut, error) {
	dir := p.dir()
	if dir == "" {
		return CreateOut{}, fail.New(503, "dev server data directory is unavailable")
	}
	merged, err := p.MergedConfig()
	if err != nil || strings.TrimSpace(merged) == "" {
		return CreateOut{}, fail.New(422, "workspace configuration is unavailable")
	}
	// Admission: one build at a time, shared with the normal strategy compile.
	if !p.BeginBuild() {
		return CreateOut{}, fail.New(409, "another build is in progress, try again when it finishes")
	}
	started := false
	defer func() {
		if !started {
			p.FinishBuild()
			p.Broadcast()
		}
	}()
	p.Broadcast()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return CreateOut{}, fail.New(500, "cannot create package directory")
	}
	p.Clean()

	key, hash, err := newPackageKey()
	if err != nil {
		return CreateOut{}, fail.New(500, "cannot generate access key")
	}
	jwt, err := randomToken(48)
	if err != nil {
		return CreateOut{}, fail.New(500, "cannot generate secret")
	}
	now := p.clock()
	generated, err := BuildConfig(merged, ConfigParams{Request: req, PasswordHash: hash, JWTSecret: jwt, Now: now})
	if err != nil {
		return CreateOut{}, fail.New(422, tasks.SafeText(err.Error()))
	}
	address := packageAddress(req.ServerHost, req.Port)
	code, err := packageConnectionCode(req.Username, key, address)
	if err != nil {
		return CreateOut{}, fail.New(500, "cannot encode connection code")
	}
	id := strings.ToLower(rand.Text())
	parent := context.Background()
	if p.Context != nil {
		if ctx := p.Context(); ctx != nil {
			parent = ctx
		}
	}
	ctx, cancel := context.WithTimeout(parent, packageBuildTimeout)
	access := Access{Username: req.Username, Key: key, AddressHint: address, ConnectionCode: code}
	t := &task{id: id, created: now, cancel: cancel, access: &access, status: Status{
		State: "building", Progress: 0.02, Message: "preparing",
	}}
	fileName := fmt.Sprintf("banbot-live-%s-%s-%s.zip", req.OS, req.Arch, now.UTC().Format("20060102150405"))
	p.add(t)
	started = true
	var center int64
	if p.Journal != nil {
		center = p.Journal.Start(ctx, req, fileName)
	}
	p.running.Add(1)
	goroutine.Detached("pkg.Service.Create", func() { p.run(ctx, cancel, t, req, generated, dir, fileName, center, now) })
	return CreateOut{TaskID: id, Access: access}, nil
}

func (p *Service) finishJournal(id int64, req Request, name string, outcome Outcome, message string) {
	if id != 0 && p.Journal != nil {
		p.Journal.Finish(id, req, name, outcome, tasks.SafeText(message))
	}
}

func (p *Service) logger() *zap.Logger {
	if p.Logger != nil {
		return p.Logger()
	}
	return zap.NewNop()
}

func (p *Service) run(ctx context.Context, cancel context.CancelFunc, t *task, req Request,
	generated *ConfigResult, dir, fileName string, center int64, now time.Time) {
	defer p.running.Done()
	defer cancel()
	defer func() {
		p.FinishBuild()
		p.Broadcast()
	}()
	fail := func(outcome Outcome, msg string) {
		msg = tasks.SafeText(msg)
		p.setStatus(t, func(st *Status) {
			st.State, st.Error, st.Message, st.Progress = "failed", msg, "failed", 1
			t.access = nil
		})
		p.finishJournal(center, req, fileName, outcome, msg)
	}
	work := filepath.Join(dir, ".work-"+t.id)
	defer os.RemoveAll(work)
	if err := os.MkdirAll(work, 0o700); err != nil {
		fail(Failed, "cannot create build directory")
		return
	}
	binName := "banbot"
	if req.OS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(work, binName)
	p.setStatus(t, func(st *Status) {
		st.Progress, st.Message = 0.1, "compiling strategies for "+req.OS+"/"+req.Arch
	})
	build := p.Build
	if build == nil {
		build = runGoBuild
	}
	output, err := build(ctx, req.OS, req.Arch, binPath)
	if err != nil {
		reason := "build failed"
		switch {
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
			reason = "build timed out"
		case errors.Is(ctx.Err(), context.Canceled):
			reason = "cancelled"
		}
		tail, _ := tasks.LogTail(output, false)
		if len(tail) > 2048 {
			tail = tail[len(tail)-2048:]
		}
		if reason == "build failed" && tail != "" {
			reason += ": " + tail
		}
		p.logger().Warn("deploy package build failed", zap.String("reason", reason))
		outcome := Failed
		if reason == "cancelled" {
			outcome = Cancelled
		}
		fail(outcome, reason)
		return
	}
	p.setStatus(t, func(st *Status) { st.Progress, st.Message = 0.85, "assembling package" })
	zipPath := filepath.Join(dir, t.id+".zip")
	size, err := WriteZip(zipPath, ZipInput{
		Req: req, Binary: binPath, BinaryName: binName, Generated: generated, Built: now,
	})
	if err != nil {
		_ = os.Remove(zipPath)
		p.logger().Warn("deploy package assemble failed", zap.Error(err))
		fail(Failed, "cannot assemble package")
		return
	}
	p.mu.Lock()
	t.path = zipPath
	t.status = Status{
		State: "ready", Progress: 1, Message: "package ready", FileName: fileName, Size: size,
		DownloadURL: "/api/dev/deploy_package_file?id=" + t.id,
	}
	p.mu.Unlock()
	p.finishJournal(center, req, fileName, Done, "")
}

// runGoBuild cross-compiles the current project (the working directory is the strategy project's main
// package, as for the editor's compile button). The dependency set is pure Go (modernc sqlite, no cgo), so CGO
// is disabled to make the cross compile independent of the host C toolchain.
func runGoBuild(ctx context.Context, goos, goarch, out string) (string, error) {
	cmd := exec.CommandContext(ctx, "go", "build", "-trimpath", "-ldflags=-s -w", "-o", out)
	env, err := childenv.Build("")
	if err != nil {
		return "", err
	}
	childenv.Exact(cmd, childenv.Set(env, "CGO_ENABLED=0", "GOOS="+goos, "GOARCH="+goarch))
	output, err := cmd.CombinedOutput()
	return string(output), err
}

// ResumeOut is the package a reloaded page continues with; TaskID is empty when there is none. Access is
// nil once the credentials were released.
type ResumeOut struct {
	TaskID string  `json:"task_id"`
	Access *Access `json:"access,omitempty"`
}

// Resume returns the newest building or ready package that was not dismissed.
func (p *Service) Resume() ResumeOut {
	p.mu.Lock()
	defer p.mu.Unlock()
	var latest *task
	for _, t := range p.tasks {
		if t.dismissed || (t.status.State != "building" && t.status.State != "ready") || p.clock().Sub(t.created) >= packageTTL {
			continue
		}
		if latest == nil || t.created.After(latest.created) {
			latest = t
		}
	}
	if latest == nil {
		return ResumeOut{}
	}
	out := ResumeOut{TaskID: latest.id}
	if latest.access != nil {
		access := *latest.access
		out.Access = &access
	}
	return out
}

// ReleaseIn drops the stored credentials of a package; Dismiss also stops Resume returning it.
type ReleaseIn struct {
	ID      string `json:"id" validate:"required,len=26,lowercase,alphanum"`
	Dismiss bool   `json:"dismiss"`
}

// ReleaseOut acknowledges a release.
type ReleaseOut struct {
	TaskID string `json:"task_id"`
}

// Release forgets the plaintext credentials of task id.
func (p *Service) Release(in ReleaseIn) (ReleaseOut, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	t := p.tasks[in.ID]
	if t == nil {
		return ReleaseOut{}, fail.New(404, "task not found")
	}
	t.access = nil
	t.dismissed = t.dismissed || in.Dismiss
	return ReleaseOut{TaskID: in.ID}, nil
}

// CancelOut acknowledges a cancellation.
type CancelOut struct {
	TaskID     string `json:"task_id"`
	Cancelling bool   `json:"cancelling"`
}

// Cancel stops the build of task id.
func (p *Service) Cancel(id string) (CancelOut, error) {
	if !packageIDPattern.MatchString(id) {
		return CancelOut{}, fail.New(400, "invalid task id")
	}
	p.mu.Lock()
	t := p.tasks[id]
	var cancel context.CancelFunc
	building := t != nil && t.status.State == "building"
	if building {
		cancel = t.cancel
	}
	p.mu.Unlock()
	if t == nil {
		return CancelOut{}, fail.New(404, "task not found")
	}
	if !building {
		return CancelOut{}, fail.New(409, "task is not building")
	}
	cancel()
	return CancelOut{TaskID: id, Cancelling: true}, nil
}

// Status reports the build state of task id.
func (p *Service) Status(id string) (Status, error) {
	status, _, ok := p.get(id)
	if !ok {
		return Status{}, fail.New(404, "task not found")
	}
	return status, nil
}

// File resolves the finished zip of task id. Defense in depth: the stored path must be a regular file
// directly in the package directory (no symlink), whatever the id was.
func (p *Service) File(id string) (path string, status Status, size int64, err error) {
	status, path, ok := p.get(id)
	if !ok || status.State != "ready" || path == "" {
		return "", Status{}, 0, fail.New(404, "package not found")
	}
	dir := p.dir()
	if dir == "" || filepath.Dir(path) != dir || !strings.HasSuffix(path, ".zip") {
		return "", Status{}, 0, fail.New(404, "package not found")
	}
	info, statErr := os.Lstat(path)
	if statErr != nil || !info.Mode().IsRegular() {
		return "", Status{}, 0, fail.New(404, "package not found")
	}
	return path, status, info.Size(), nil
}

// IDIn names one package task.
type IDIn struct {
	ID string `json:"id" query:"id" validate:"required,len=26,lowercase,alphanum" jsonschema:"Package task ID returned by create_deploy_package"`
}
