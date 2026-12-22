package editor

import (
	"os"
	"path/filepath"
	"strings"
)

// FileNode is one entry of the project tree.
type FileNode struct {
	Path  string `json:"path"`            // relative path
	Size  int64  `json:"size,omitempty"`  // file size, absent for folders
	Stamp int64  `json:"stamp,omitempty"` // modification time in ms, absent for folders
}

// Tree lists the files and folders of the strategy project, skipping hidden entries and the private data
// directories. Folders end with a slash.
func (p *Project) Tree() ([]FileNode, error) {
	baseDir, err := p.RootDir()
	if err != nil {
		return nil, err
	}

	files := []FileNode{} // an empty project is an empty list, not null
	// 遍历目录
	err = filepath.Walk(baseDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if (info.IsDir() || info.Mode()&os.ModeSymlink != 0) && p.InPrivateDir(path) {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(info.Name(), ".") {
			return nil
		}

		// 计算相对路径
		relPath, err := filepath.Rel(baseDir, path)
		if err != nil {
			return err
		}

		if relPath == "." {
			return nil
		}
		relPath = strings.ReplaceAll(relPath, "\\", "/")

		if info.IsDir() {
			// 对于目录，添加末尾斜杠
			files = append(files, FileNode{
				Path: relPath + "/",
			})
		} else {
			files = append(files, FileNode{
				Path:  relPath,
				Size:  info.Size(),
				Stamp: info.ModTime().UnixMilli(),
			})
		}

		return nil
	})

	if err != nil {
		return nil, err
	}

	return files, nil
}
