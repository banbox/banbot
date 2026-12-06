package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"regexp"
	"slices"

	"github.com/banbox/banbot/kb"
)

const generatedNotice = "<!-- Generated from kb/skills. Regenerate with go run ./packaging/mcp. -->\n\n"
const researchAccess = "With the packaged read-only research server, use the available read tools. For submission, cancellation, downloads, and other writes, ask the user to run the action in Banbot and provide the resulting task ID or output before continuing."
const liveAccess = "Live diagnostics require a separately configured, authorized live MCP connection. The packaged server serves local read-only research. If no authorized live connection is available, ask the operator to provide the diagnostic results."

var skillDescriptions = map[string]string{
	"banbot-live-ops":     "Review Banbot live status, risks, orders, and logs with an authorized live connection. Follow the operator approval workflow for live changes.",
	"banbot-optimize":     "Plan and review Banbot parameter searches, optimization trials, rolling windows, and out-of-sample robustness.",
	"banbot-script-ops":   "Activate, roll back, disable and monitor Banbot scripts, following confirmation, approval and blocked-operation responses.",
	"banbot-script-write": "Write, validate and trial-run Banbot JavaScript scripts for research, filters and signals, then save a version.",
	"banbot-research":     "Review Banbot strategy parameters and data coverage, plan backtests, and compare research results and assumptions.",
}

var skillDirs = []string{"claude-plugin/skills", "skills"}
var skillVersionPattern = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+$`)

func main() {
	check := flag.Bool("check", false, "verify that the distributed skills match kb/skills")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := syncSkills("packaging/mcp", *check); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func syncSkills(dir string, check bool) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()

	plugin, err := root.Lstat("claude-plugin")
	if err != nil {
		return err
	}
	if !plugin.IsDir() {
		return errors.New("claude-plugin must be a directory")
	}
	raw, err := root.ReadFile("claude-plugin/.claude-plugin/plugin.json")
	if err != nil {
		return err
	}
	var manifest struct{ Version string }
	if err := json.Unmarshal(raw, &manifest); err != nil || !skillVersionPattern.MatchString(manifest.Version) {
		return errors.New("plugin manifest requires a numeric major.minor.patch version")
	}

	contents := make(map[string][]byte)
	for _, name := range kb.ListSkills() {
		description, ok := skillDescriptions[name]
		if !ok {
			return fmt.Errorf("missing packaging description for skill %q", name)
		}
		body, err := kb.GetSkill(name)
		if err != nil {
			return err
		}
		access := researchAccess
		if name == "banbot-live-ops" {
			access = liveAccess
		}
		contents[name] = fmt.Appendf(nil, "---\nname: %s\ndescription: %q\nmetadata:\n  version: %q\n---\n\n%s%s\n\n%s",
			name, description, manifest.Version, generatedNotice, access, body)
	}

	names := slices.Sorted(maps.Keys(contents))
	var drift []error
	for _, skillDir := range skillDirs {
		expected := map[string]fs.FileMode{skillDir: fs.ModeDir}
		for name := range contents {
			expected[path.Join(skillDir, name)] = fs.ModeDir
			expected[path.Join(skillDir, name, "SKILL.md")] = 0
		}
		err := fs.WalkDir(root.FS(), skillDir, func(name string, entry fs.DirEntry, err error) error {
			if name == skillDir && errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			mode, ok := expected[name]
			if !ok || entry.Type() != mode {
				return fmt.Errorf("unexpected entry %s", name)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	for _, skillDir := range skillDirs {
		for _, name := range names {
			file := path.Join(skillDir, name, "SKILL.md")
			actual, err := root.ReadFile(file)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			if bytes.Equal(actual, contents[name]) {
				continue
			}
			if check {
				drift = append(drift, fmt.Errorf("%s has drifted; run go run ./packaging/mcp", file))
				continue
			}
			if err := root.MkdirAll(path.Dir(file), 0755); err != nil {
				return err
			}
			// Replace the directory entry so existing hard links keep their contents.
			temp := ".skill-" + rand.Text()
			if err := root.WriteFile(temp, contents[name], 0644); err != nil {
				_ = root.Remove(temp)
				return err
			}
			if err := root.Rename(temp, file); err != nil {
				_ = root.Remove(temp)
				return err
			}
		}
	}
	return errors.Join(drift...)
}
