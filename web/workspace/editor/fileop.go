package editor

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/pkg/fsx"

	workspacetask "github.com/banbox/banbot/web/workspace/task"
)

// FileOp is one editor file operation: newFile, newFolder, rename, cut, copy or delete of Path, with Target the
// new name or the destination folder.
type FileOp struct {
	Op     string `json:"op"`
	Path   string `json:"path"`
	Target string `json:"target,omitempty"`
}

// FileOp runs one editor file operation below the project root.
func (p *Project) FileOp(op FileOp) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	baseDir, err := p.RootDir()
	if err != nil {
		return err
	}
	baseDir, err = filepath.EvalSymlinks(baseDir)
	if err != nil {
		return err
	}
	srcPath, err := p.OpPath(baseDir, filepath.Join(baseDir, op.Path), false)
	if err != nil {
		return err
	}
	// rename/cut/delete must not act on the root dir itself
	if srcPath == filepath.Clean(baseDir) && (op.Op == "rename" || op.Op == "cut" || op.Op == "delete") {
		return &Error{Status: 400, Message: "cannot modify root dir"}
	}
	var targetPath string
	switch op.Op {
	case "newFile", "newFolder":
		targetPath = filepath.Join(srcPath, op.Target)
	case "rename":
		targetPath = filepath.Join(filepath.Dir(srcPath), op.Target)
	case "cut", "copy":
		targetPath = filepath.Join(baseDir, op.Target, filepath.Base(srcPath))
	}
	switch op.Op {
	case "rename", "cut", "copy", "delete":
		if _, err := p.OpPath(baseDir, srcPath, true); err != nil {
			return err
		}
	}
	if targetPath != "" {
		targetPath, err = p.OpPath(baseDir, targetPath, true)
		if err != nil {
			return err
		}
	}
	if op.Op == "copy" || op.Op == "cut" {
		if workspacetask.PathWithin(targetPath, srcPath) {
			return &Error{Status: 400, Message: "target is inside source"}
		}
		if err := p.checkCopyPaths(baseDir, srcPath, targetPath); err != nil {
			return err
		}
	}

	// Nothing here replaces an existing entry: os.Create truncates and os.Rename overwrites silently.
	if targetPath != "" {
		existing, err := os.Lstat(targetPath)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if err == nil {
			source, srcErr := os.Lstat(srcPath)
			// renaming only the letter case finds the source itself on case-insensitive file systems
			if op.Op != "rename" || srcErr != nil || !os.SameFile(existing, source) {
				return &Error{Status: 409, Message: "target already exists: " + filepath.Base(targetPath)}
			}
		}
	}

	switch op.Op {
	case "newFile":
		file, err := os.Create(targetPath)
		if err != nil {
			return err
		}
		file.Close()

	case "newFolder":
		if err = os.MkdirAll(targetPath, 0755); err != nil {
			return err
		}

	case "rename":
		if err = os.Rename(srcPath, targetPath); err != nil {
			return err
		}

	case "cut":
		if err = fsx.MovePath(srcPath, targetPath); err != nil {
			return err
		}

	case "copy":
		if err = fsx.CopyDir(srcPath, targetPath); err != nil {
			return err
		}

	case "delete":
		if err = os.RemoveAll(srcPath); err != nil {
			return err
		}

	default:
		return fmt.Errorf("unsupport operation: %s", op.Op)
	}

	return nil
}
