package common

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/workspace/runcfg"
)

// Workspace is the configuration this server runs with, which lies below the configs an MCP client submits.
func (s *Core) Workspace() runcfg.Workspace {
	res := runcfg.Workspace{}
	// a missing data directory or file only means there is nothing to lay below
	if files, err := config.ConfigFilePaths(&config.LoadOptions{DataDir: s.DataDir(), Configs: s.ConfigPaths}); err == nil {
		seen := make(map[string]bool, len(files))
		for _, file := range files {
			if !seen[file] {
				seen[file] = true
				res.Files = append(res.Files, file)
			}
		}
	}
	if s.SetupArgs != nil {
		res.Inline = s.SetupArgs.ConfigData
	}
	return res
}
