package runner

import (
	"errors"
	"fmt"
	"github.com/banbox/banbot/internal/fsroot"
	"slices"
)

// confineFiles resolves every file path of the run configuration (the replay archive chunks and the run artifact)
// through c.Files, so that a configuration cannot read or write outside the data directory the host granted: a
// relative path is taken below the root, `..`, absolute paths outside it and symbolic links leading out of it are
// rejected. A configuration that names a path without a host-provided root is rejected (a nil Files grants
// nothing); one without paths needs none. The resolved absolute paths replace the configured ones, on a private
// copy of the chunk list.
func (c *Config) confineFiles() error {
	if len(c.Chunks) == 0 && c.ArtifactPath == "" {
		return nil
	}
	root := fsroot.RootOf(c.Files)
	if root == nil {
		return errors.New("runner: the configuration names files (archive chunks or an artifact path) but has no data directory root; the host must set Config.Files")
	}
	c.Chunks = slices.Clone(c.Chunks)
	for i := range c.Chunks {
		path, err := root.Resolve(c.Chunks[i].Path)
		if err != nil {
			return fmt.Errorf("runner: chunk %d: %w", i, err)
		}
		c.Chunks[i].Path = path
		c.Chunks[i].Files = c.Files
	}
	if c.ArtifactPath != "" {
		path, err := root.Resolve(c.ArtifactPath)
		if err != nil {
			return fmt.Errorf("runner: artifact path: %w", err)
		}
		c.ArtifactPath = path
	}
	return nil
}
