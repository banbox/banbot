package deploy

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/core"
)

// Seed the robot with trusted workspace assets. The child may update its own
// copy through ServeStaticAt when the workspace has no current distribution.
func copyDeployAssets(deploy *os.Root, dataDir string) error {
	robot, err := deploy.OpenRoot("robot")
	if err != nil {
		return err
	}
	defer robot.Close()
	if info, err := robot.Lstat("uidist"); err == nil && !info.IsDir() {
		return errDeployStorage
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if currentDeployAssets(robot) {
		return nil
	}
	workspace, err := os.OpenRoot(dataDir)
	if err != nil {
		return err
	}
	defer workspace.Close()
	info, err := workspace.Lstat("uidist")
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || !info.IsDir() {
		return errDeployStorage
	}
	if !currentDeployAssets(workspace) {
		return nil
	}
	const stage = ".deploy-uidist"
	if err := robot.RemoveAll(stage); err != nil {
		return err
	}
	defer robot.RemoveAll(stage)
	if err := fs.WalkDir(workspace.FS(), "uidist", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel("uidist", filepath.FromSlash(path))
		if err != nil {
			return err
		}
		target := filepath.Join(stage, relative)
		switch {
		case entry.IsDir():
			return robot.Mkdir(target, 0700)
		case entry.Type().IsRegular():
			return copyDeployAsset(workspace, robot, filepath.FromSlash(path), target)
		default:
			return errDeployStorage
		}
	}); err != nil {
		return err
	}
	if err := robot.RemoveAll("uidist"); err != nil {
		return err
	}
	return robot.Rename(stage, "uidist")
}

func currentDeployAssets(root *os.Root) bool {
	index, err := root.Lstat("uidist/index.html")
	if err != nil || !index.Mode().IsRegular() {
		return false
	}
	path := "uidist/version.txt"
	version, err := root.Lstat(path)
	if err != nil || !version.Mode().IsRegular() || version.Size() != int64(len(core.UIVersion)) {
		return false
	}
	data, err := root.ReadFile(path)
	return err == nil && string(data) == core.UIVersion
}

func copyDeployAsset(source, destination *os.Root, path, target string) error {
	from, err := source.Open(path)
	if err != nil {
		return err
	}
	defer from.Close()
	to, err := destination.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = io.Copy(to, from)
	return errors.Join(err, to.Close())
}
