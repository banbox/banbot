package task

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"time"

	"github.com/banbox/banbot/orm/ormu"
)

var buildPlatform = regexp.MustCompile(`^[a-z0-9]{1,24}$`)

// ValidBuildPlatform reports whether s is acceptable as a GOOS or GOARCH value of a build task.
func ValidBuildPlatform(s string) bool { return buildPlatform.MatchString(s) }

// ErrArtifactGone means the recorded artifact file is missing or no longer the file that was built.
var ErrArtifactGone = errors.New("build artifact is unavailable")

// BuildSummary is the part of a build task shown by the task center.
type BuildSummary struct {
	OS       string `json:"os"`
	Arch     string `json:"arch"`
	Name     string `json:"name"`
	Artifact bool   `json:"artifact"`
}

// BuildInfo is stored as the info column of a build task row.
type BuildInfo struct {
	BuildSummary
	Target  string `json:"target"`
	Size    int64  `json:"size,omitempty"`
	ModTime int64  `json:"modTime,omitempty"`
	Log     string `json:"log,omitempty"`
	Partial bool   `json:"partial,omitempty"`
	Error   string `json:"error,omitempty"`
}

// ParseBuild decodes the info of a build task row.
func ParseBuild(task *ormu.Task) (*BuildInfo, bool) {
	var info BuildInfo
	if json.Unmarshal([]byte(task.Info), &info) != nil {
		return nil, false
	}
	return &info, true
}

// RegisterBuild stores a running build task for info.
func RegisterBuild(ctx context.Context, qu *ormu.Queries, info *BuildInfo) (*ormu.Task, error) {
	raw, err := json.Marshal(info)
	if err != nil {
		return nil, err
	}
	return qu.AddTask(ctx, ormu.AddTaskParams{
		Mode: ModeBuild, CreateAt: time.Now().UnixMilli(), Status: ormu.BtStatusRunning, Info: string(raw),
	})
}

// Finish records the outcome of a build: the redacted tail of its output and either the error or the
// size and modification time of the produced file at outputPath. It returns the final status.
func (info *BuildInfo) Finish(output []byte, outputPath string, buildErr error) int64 {
	info.Log, info.Partial = LogTail(string(output), false)
	if buildErr != nil {
		info.Error = SafeText(buildErr.Error())
		return ormu.BtStatusFail
	}
	if stat, err := os.Lstat(outputPath); err == nil && stat.Mode().IsRegular() {
		info.Artifact, info.Size, info.ModTime = true, stat.Size(), stat.ModTime().UnixNano()
	}
	return ormu.BtStatusDone
}

// WriteBuild stores the final state of a build task.
func WriteBuild(ctx context.Context, qu *ormu.Queries, id, status int64, info *BuildInfo) error {
	raw, err := json.Marshal(info)
	if err != nil {
		return err
	}
	return qu.UpdateTask(ctx, ormu.UpdateTaskParams{ID: id, Status: status, Progress: 1, Info: string(raw)})
}

// OpenArtifact reopens the recorded artifact at path through a root at base, so a changed directory
// or symlink cannot redirect retrieval outside base. The file must still be the regular file of the
// recorded size and modification time.
func (info *BuildInfo) OpenArtifact(base, path string) (*os.File, error) {
	base, err := filepath.EvalSymlinks(base)
	if err != nil {
		return nil, ErrArtifactGone
	}
	rel, err := filepath.Rel(base, path)
	if err != nil || !filepath.IsLocal(rel) {
		return nil, ErrArtifactGone
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		return nil, ErrArtifactGone
	}
	defer root.Close()
	file, err := root.Open(rel)
	if err != nil {
		return nil, ErrArtifactGone
	}
	stat, err := file.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Size() != info.Size || stat.ModTime().UnixNano() != info.ModTime {
		file.Close()
		return nil, ErrArtifactGone
	}
	return file, nil
}

// ArtifactStatus is the downloadable file a finished build task produced.
type ArtifactStatus struct {
	TaskID    int64  `json:"task_id"`
	Stage     string `json:"stage"`
	Available bool   `json:"available"`
	Name      string `json:"name"`
	OS        string `json:"os"`
	Arch      string `json:"arch"`
	Size      int64  `json:"size"`
	Partial   bool   `json:"partial"`
	Download  string `json:"download"`
}

// ArtifactOf describes the build artifact of a task; ok is false for any other task.
func ArtifactOf(task *ormu.Task) (ArtifactStatus, bool) {
	info, ok := ParseBuild(task)
	if !ok || task.Mode != ModeBuild {
		return ArtifactStatus{}, false
	}
	stage, _ := Lifecycle(task.Status)
	return ArtifactStatus{TaskID: task.ID, Stage: stage, Available: info.Artifact && task.Status == ormu.BtStatusDone,
		Name: info.Name, OS: info.OS, Arch: info.Arch, Size: info.Size, Partial: info.Partial,
		Download: "/api/dev/task_artifact?id=" + strconv.FormatInt(task.ID, 10)}, true
}
