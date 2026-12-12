package dev

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	tasks "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
	"golang.org/x/crypto/bcrypt"
)

// Live deployment package export: POST /api/dev/deploy_package builds a zip
// (cross-compiled binary with the current strategies + generated live config
// + start scripts) in the background. The plaintext access key exists only in
// the creation response; the server and the package keep a bcrypt hash only.

const (
	packageDirName      = "deploy-packages"
	packageTTL          = 24 * time.Hour
	packageBuildTimeout = 10 * time.Minute
	packageBodyLimit    = 8 << 10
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

type packageTurnstile struct {
	SiteKey   string `json:"site_key"`
	SecretKey string `json:"secret_key"`
}

type packageRequest struct {
	OS             string            `json:"os"`
	Arch           string            `json:"arch"`
	ServerHost     string            `json:"server_host"`
	Port           int               `json:"port"`
	Username       string            `json:"username"`
	Role           string            `json:"role"`
	IncludeSecrets bool              `json:"include_secrets"`
	Turnstile      *packageTurnstile `json:"turnstile"`
	// Captcha selects the login captcha: "pow" (built-in, default), "turnstile" or "none".
	Captcha string `json:"captcha"`
}

type packageAccess struct {
	Username       string `json:"username"`
	Key            string `json:"key"`
	AddressHint    string `json:"address_hint"`
	ConnectionCode string `json:"connection_code"`
}

type packageStatus struct {
	State       string  `json:"state"`
	Progress    float64 `json:"progress"`
	Message     string  `json:"message"`
	Error       string  `json:"error,omitempty"`
	FileName    string  `json:"file_name,omitempty"`
	Size        int64   `json:"size,omitempty"`
	DownloadURL string  `json:"download_url,omitempty"`
}

type packageTask struct {
	id      string
	created time.Time
	cancel  context.CancelFunc
	path    string // absolute zip path, set only when ready
	status  packageStatus
}

// packageBuildFunc compiles the current project for the target platform into
// out and returns the (possibly truncated) compiler output.
type packageBuildFunc func(ctx context.Context, goos, goarch, out string) (string, error)

type packageService struct {
	mu    sync.Mutex
	tasks map[string]*packageTask
	build packageBuildFunc // nil uses runGoBuild
	now   func() time.Time // nil uses time.Now
	// running counts build goroutines that have not fully returned (work
	// directory removal and task-center writes happen after the task status
	// turns terminal); Wait on it before removing the data directory.
	running sync.WaitGroup
}

func (p *packageService) clock() time.Time {
	if p.now != nil {
		return p.now()
	}
	return time.Now()
}

func (p *packageService) setStatus(t *packageTask, update func(*packageStatus)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	update(&t.status)
}

func (p *packageService) get(id string) (packageStatus, string, bool) {
	if !packageIDPattern.MatchString(id) {
		return packageStatus{}, "", false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	task := p.tasks[id]
	if task == nil {
		return packageStatus{}, "", false
	}
	return task.status, task.path, true
}

func (p *packageService) add(t *packageTask) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.tasks == nil {
		p.tasks = make(map[string]*packageTask)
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

func (s *DevServer) packageDir() string {
	dir := s.DataDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, packageDirName)
}

// cleanPackages removes package files and work directories older than 24h and
// forgets the matching finished tasks.
func (s *DevServer) cleanPackages() {
	dir := s.packageDir()
	if dir == "" {
		return
	}
	now := s.packages.clock()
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
	s.packages.mu.Lock()
	defer s.packages.mu.Unlock()
	for id, task := range s.packages.tasks {
		if task.status.State != "building" && now.Sub(task.created) >= packageTTL {
			delete(s.packages.tasks, id)
		}
	}
}

func (s *DevServer) regPackageAPI(api fiber.Router) {
	s.cleanPackages()
	api.Post("/deploy_package", devSameOrigin, s.createDeployPackage)
	api.Post("/deploy_package_cancel", devSameOrigin, s.cancelDeployPackage)
	api.Get("/deploy_package_status", s.getDeployPackageStatus)
	api.Get("/deploy_package_file", devSameOrigin, s.getDeployPackageFile)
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

// normalizePackageRequest validates and fills defaults.
func normalizePackageRequest(req *packageRequest) error {
	req.OS, req.Arch = strings.ToLower(strings.TrimSpace(req.OS)), strings.ToLower(strings.TrimSpace(req.Arch))
	if req.OS != "linux" && req.OS != "windows" {
		return fiber.NewError(fiber.StatusBadRequest, "os must be linux or windows")
	}
	if req.Arch != "amd64" && req.Arch != "arm64" {
		return fiber.NewError(fiber.StatusBadRequest, "arch must be amd64 or arm64")
	}
	if req.Port == 0 {
		req.Port = packageDefaultPort
	}
	if req.Port < 1 || req.Port > 65535 {
		return fiber.NewError(fiber.StatusBadRequest, "port must be between 1 and 65535")
	}
	req.ServerHost = strings.TrimSpace(req.ServerHost)
	if ip := net.ParseIP(req.ServerHost); ip != nil && ip.To4() == nil {
		req.ServerHost = "[" + req.ServerHost + "]"
	}
	if !packageHostValid(req.ServerHost) {
		return fiber.NewError(fiber.StatusBadRequest, "server_host must be a bare domain name or IP address without scheme, port or path")
	}
	if req.Username == "" {
		req.Username = packageDefaultUser
	}
	if !packageUserPattern.MatchString(req.Username) {
		return fiber.NewError(fiber.StatusBadRequest, "username may contain letters, digits, '_', '.', '-' (1-32 characters, starting with a letter or digit)")
	}
	switch req.Role {
	case "":
		req.Role = packageDefaultRole
	case "read", "trade", "admin":
	default:
		return fiber.NewError(fiber.StatusBadRequest, "role must be read, trade or admin")
	}
	if t := req.Turnstile; t != nil {
		t.SiteKey, t.SecretKey = strings.TrimSpace(t.SiteKey), strings.TrimSpace(t.SecretKey)
		if t.SiteKey == "" && t.SecretKey == "" {
			req.Turnstile = nil
		} else if t.SiteKey == "" {
			return fiber.NewError(fiber.StatusBadRequest, "turnstile.site_key is required when turnstile is configured")
		} else if !packageKeyPattern.MatchString(t.SiteKey) || (t.SecretKey != "" && !packageKeyPattern.MatchString(t.SecretKey)) {
			return fiber.NewError(fiber.StatusBadRequest, "turnstile keys contain unsupported characters")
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
			return fiber.NewError(fiber.StatusBadRequest, "captcha=pow cannot be combined with turnstile parameters")
		}
	case "turnstile":
		if req.Turnstile == nil {
			return fiber.NewError(fiber.StatusBadRequest, "captcha=turnstile requires turnstile.site_key")
		}
	case "none":
		req.Turnstile = nil
	default:
		return fiber.NewError(fiber.StatusBadRequest, "captcha must be pow, turnstile or none")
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

func packageBody(c *fiber.Ctx, dst any) error {
	media, _, _ := mime.ParseMediaType(c.Get(fiber.HeaderContentType))
	if media != fiber.MIMEApplicationJSON {
		return fiber.NewError(fiber.StatusUnsupportedMediaType, "expected application/json")
	}
	body := c.Body()
	if len(body) > packageBodyLimit {
		return fiber.NewError(fiber.StatusRequestEntityTooLarge, "request body too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil || decoder.Decode(new(any)) != io.EOF {
		return fiber.NewError(fiber.StatusBadRequest, "invalid request body")
	}
	return nil
}

func (s *DevServer) createDeployPackage(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	var req packageRequest
	if err := packageBody(c, &req); err != nil {
		return err
	}
	if err := normalizePackageRequest(&req); err != nil {
		return err
	}
	dir := s.packageDir()
	if dir == "" {
		return fiber.NewError(fiber.StatusServiceUnavailable, "dev server data directory is unavailable")
	}
	merged, err := s.MergeConfig("")
	if err != nil || strings.TrimSpace(merged) == "" {
		return fiber.NewError(fiber.StatusUnprocessableEntity, "workspace configuration is unavailable")
	}
	// Admission: one build at a time, shared with the normal strategy compile.
	if !s.beginBuild() {
		return fiber.NewError(fiber.StatusConflict, "another build is in progress, try again when it finishes")
	}
	started := false
	defer func() {
		if !started {
			s.finishBuild()
			s.BroadcastStatus()
		}
	}()
	s.BroadcastStatus()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "cannot create package directory")
	}
	s.cleanPackages()

	key, hash, err := newPackageKey()
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "cannot generate access key")
	}
	jwt, err := randomToken(48)
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "cannot generate secret")
	}
	now := s.packages.clock()
	generated, err := buildPackageConfig(merged, packageConfigParams{Request: req, PasswordHash: hash, JWTSecret: jwt, Now: now})
	if err != nil {
		return fiber.NewError(fiber.StatusUnprocessableEntity, tasks.SafeText(err.Error()))
	}
	address := packageAddress(req.ServerHost, req.Port)
	code, err := packageConnectionCode(req.Username, key, address)
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "cannot encode connection code")
	}
	id := strings.ToLower(rand.Text())
	parent := s.ctx
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, packageBuildTimeout)
	task := &packageTask{id: id, created: now, cancel: cancel, status: packageStatus{
		State: "building", Progress: 0.02, Message: "preparing",
	}}
	fileName := fmt.Sprintf("banbot-live-%s-%s-%s.zip", req.OS, req.Arch, now.UTC().Format("20060102150405"))
	s.packages.add(task)
	started = true
	center := s.registerPackageTask(ctx, req, fileName)
	s.packages.running.Add(1)
	go s.runPackageBuild(ctx, cancel, task, req, generated, dir, fileName, center, now)
	return c.JSON(fiber.Map{"data": fiber.Map{
		"task_id": id,
		"access": packageAccess{
			Username: req.Username, Key: key, AddressHint: address, ConnectionCode: code,
		},
	}})
}

func (s *DevServer) registerPackageTask(ctx context.Context, req packageRequest, name string) int64 {
	info := buildTaskInfo{
		taskCenterBuild: taskCenterBuild{OS: req.OS, Arch: req.Arch, Name: name},
		Target:          "deploy_package",
	}
	task, err := s.registerBuildTask(ctx, &info)
	if err != nil || task == nil {
		return 0
	}
	return task.ID
}

func (s *DevServer) finishPackageCenter(id int64, req packageRequest, name string, status int64, message string) {
	if id == 0 {
		return
	}
	info := buildTaskInfo{
		taskCenterBuild: taskCenterBuild{OS: req.OS, Arch: req.Arch, Name: name},
		Target:          "deploy_package",
	}
	if status == ormu.BtStatusFail {
		info.Error = tasks.SafeText(message)
	}
	if err := s.writeBuildResult(id, status, &info); err != nil {
		s.logger().Error("save deploy package task result", zap.Int64("task", id), zap.Error(err))
	}
}

func (s *DevServer) runPackageBuild(ctx context.Context, cancel context.CancelFunc, task *packageTask, req packageRequest,
	generated *packageConfigResult, dir, fileName string, center int64, now time.Time) {
	defer s.packages.running.Done()
	defer cancel()
	defer func() {
		s.finishBuild()
		s.BroadcastStatus()
	}()
	fail := func(status int64, msg string) {
		msg = tasks.SafeText(msg)
		s.packages.setStatus(task, func(st *packageStatus) {
			st.State, st.Error, st.Message, st.Progress = "failed", msg, "failed", 1
		})
		s.finishPackageCenter(center, req, fileName, status, msg)
	}
	work := filepath.Join(dir, ".work-"+task.id)
	defer os.RemoveAll(work)
	if err := os.MkdirAll(work, 0o700); err != nil {
		fail(ormu.BtStatusFail, "cannot create build directory")
		return
	}
	binName := "banbot"
	if req.OS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(work, binName)
	s.packages.setStatus(task, func(st *packageStatus) {
		st.Progress, st.Message = 0.1, "compiling strategies for "+req.OS+"/"+req.Arch
	})
	build := s.packages.build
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
		s.logger().Warn("deploy package build failed", zap.String("reason", reason))
		status := int64(ormu.BtStatusFail)
		if reason == "cancelled" {
			status = btStatusCancelled
		}
		fail(status, reason)
		return
	}
	s.packages.setStatus(task, func(st *packageStatus) { st.Progress, st.Message = 0.85, "assembling package" })
	zipPath := filepath.Join(dir, task.id+".zip")
	size, err := writePackageZip(zipPath, packageZipInput{
		Req: req, Binary: binPath, BinaryName: binName, Generated: generated, Built: now,
	})
	if err != nil {
		_ = os.Remove(zipPath)
		s.logger().Warn("deploy package assemble failed", zap.Error(err))
		fail(ormu.BtStatusFail, "cannot assemble package")
		return
	}
	s.packages.mu.Lock()
	task.path = zipPath
	task.status = packageStatus{
		State: "ready", Progress: 1, Message: "package ready", FileName: fileName, Size: size,
		DownloadURL: "/api/dev/deploy_package_file?id=" + task.id,
	}
	s.packages.mu.Unlock()
	s.finishPackageCenter(center, req, fileName, ormu.BtStatusDone, "")
}

// runGoBuild cross-compiles the current project (the working directory is the
// strategy project's main package, as for the editor's compile button). The
// dependency set is pure Go (modernc sqlite, no cgo), so CGO is disabled to make
// the cross compile independent of the host C toolchain.
func runGoBuild(ctx context.Context, goos, goarch, out string) (string, error) {
	cmd := exec.CommandContext(ctx, "go", "build", "-trimpath", "-ldflags=-s -w", "-o", out)
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS="+goos, "GOARCH="+goarch)
	output, err := cmd.CombinedOutput()
	return string(output), err
}

func (s *DevServer) cancelDeployPackage(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	id := c.Query("id")
	if !packageIDPattern.MatchString(id) {
		return fiber.NewError(fiber.StatusBadRequest, "invalid task id")
	}
	s.packages.mu.Lock()
	task := s.packages.tasks[id]
	var cancel context.CancelFunc
	building := task != nil && task.status.State == "building"
	if building {
		cancel = task.cancel
	}
	s.packages.mu.Unlock()
	if task == nil {
		return fiber.ErrNotFound
	}
	if !building {
		return fiber.NewError(fiber.StatusConflict, "task is not building")
	}
	cancel()
	return c.JSON(fiber.Map{"data": fiber.Map{"task_id": id, "cancelling": true}})
}

func (s *DevServer) getDeployPackageStatus(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	status, err := s.getDeployPackageStatusCore(c.Query("id"))
	if err != nil {
		return err
	}
	return c.JSON(fiber.Map{"data": status})
}

func (s *DevServer) getDeployPackageStatusCore(id string) (packageStatus, error) {
	status, _, ok := s.packages.get(id)
	if !ok {
		return packageStatus{}, fiber.ErrNotFound
	}
	return status, nil
}

func (s *DevServer) getDeployPackageFile(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	status, path, ok := s.packages.get(c.Query("id"))
	if !ok || status.State != "ready" || path == "" {
		return fiber.ErrNotFound
	}
	dir := s.packageDir()
	// Defense in depth: the stored path must be a regular file directly in the
	// package directory (no symlink), whatever the id was.
	if dir == "" || filepath.Dir(path) != dir || !strings.HasSuffix(path, ".zip") {
		return fiber.ErrNotFound
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return fiber.ErrNotFound
	}
	file, err := os.Open(path)
	if err != nil {
		return fiber.ErrNotFound
	}
	c.Set(fiber.HeaderContentDisposition, mime.FormatMediaType("attachment", map[string]string{"filename": status.FileName}))
	c.Set(fiber.HeaderContentType, "application/zip")
	c.Set("X-Content-Type-Options", "nosniff")
	return c.Status(http.StatusOK).SendStream(file, int(info.Size()))
}
