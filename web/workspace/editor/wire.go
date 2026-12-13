package editor

import "context"

// Wire shapes of the editor routes and strategy tools.

// TreeOut is the file tree of the strategy project.
type TreeOut struct {
	Items []FileNode `json:"items"`
}

// StrategiesOut lists the registered strategy names.
type StrategiesOut struct {
	Strategies []string `json:"strategies"`
}

// NewStrategyIn creates a strategy source file.
type NewStrategyIn struct {
	Folder        string `json:"folder" validate:"required"`
	Name          string `json:"name" validate:"required"`
	AgentScaffold bool   `json:"agent_scaffold,omitempty"`
}

// TextIn names one editor text file.
type TextIn struct {
	Path string `json:"path" query:"path" validate:"required" jsonschema:"Project relative path, or a $ / @ data directory alias"`
}

// TextsIn names several text files.
type TextsIn struct {
	Paths []string `json:"paths" query:"paths" validate:"required,min=1,max=20"`
}

// TextsOut maps each requested path that exists to its content.
type TextsOut struct {
	Files map[string]string `json:"files"`
}

// SaveOut is the digest of the saved file.
type SaveOut struct {
	Digest string `json:"digest"`
}

// BuildIn is a strategy build request.
type BuildIn struct {
	OS   string `json:"os,omitempty"`
	Arch string `json:"arch,omitempty"`
	Path string `json:"path,omitempty"`
}

// BuildOut is the task of a build.
type BuildOut struct {
	TaskID int64 `json:"task_id"`
}

// BuildEnvsOut lists the buildable GOOS/GOARCH pairs.
type BuildEnvsOut struct {
	Items []string `json:"items"`
}

// TreeOf is the file tree of the strategy project.
func (p *Project) TreeOf(context.Context, struct{}) (TreeOut, error) {
	nodes, err := p.Tree()
	return TreeOut{Items: nodes}, err
}

// ReadOne reads one text file.
func (p *Project) ReadOne(_ context.Context, in TextIn) (Text, error) { return p.ReadText(in.Path) }

// ReadMany reads several text files; missing files are left out.
func (p *Project) ReadMany(_ context.Context, in TextsIn) (TextsOut, error) {
	files, err := p.ReadTexts(in.Paths)
	return TextsOut{Files: files}, err
}

// Envs lists the buildable GOOS/GOARCH pairs.
func Envs(ctx context.Context, _ struct{}) (BuildEnvsOut, error) {
	items, err := BuildEnvs(ctx)
	return BuildEnvsOut{Items: items}, err
}
