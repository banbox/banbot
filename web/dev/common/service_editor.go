package common

import (
	"github.com/banbox/banbot/web/workspace/editor"
	"github.com/banbox/banbot/web/workspace/pkg"
)

// project is this server's strategy project and data directory; it serializes the project's file operations.
func (s *Core) Project() *editor.Project {
	s.Lazy.mu.Lock()
	defer s.Lazy.mu.Unlock()
	if s.Lazy.Project == nil {
		s.Lazy.Project = &editor.Project{
			StrategyDir: s.StrategyDir, DataDir: s.DataDir, Expand: s.ParsePath,
			PrivateDirs: []string{"deploy", pkg.DirName},
		}
	}
	return s.Lazy.Project
}

func (s *Core) GetRootDir() (string, error) { return s.Project().RootDir() }

func (s *Core) ProjectPath(path string) (string, error) { return s.Project().ParsePath(path) }
