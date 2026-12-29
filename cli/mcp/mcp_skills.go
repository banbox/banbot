package mcp

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/kb"
	"github.com/banbox/banbot/pkg/sysx"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/spf13/cobra"
)

const skillMarker = "<!-- banbot-skill: managed by `bot mcp skills install` -->"

// skillsDir returns where a client reads Agent Skills (SKILL.md folders).
// Verified: Claude Code (~/.claude/skills, .claude/skills) and Codex
// ($CODEX_HOME/skills). Other clients need an explicit --dir.
func skillsDir(client, scope, project string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	switch client {
	case pairing.ClientClaudeCode:
		if scope == "project" {
			return filepath.Join(project, ".claude", "skills"), nil
		}
		return filepath.Join(home, ".claude", "skills"), nil
	case pairing.ClientCodex:
		if v := os.Getenv("CODEX_HOME"); v != "" {
			return filepath.Join(v, "skills"), nil
		}
		return filepath.Join(home, ".codex", "skills"), nil
	}
	return "", fmt.Errorf("%s has no verified skills directory; pass --dir to choose one (the MCP tools list_skills/get_skill still work)", client)
}

func skillDescription(body string) string {
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "<!--") {
			continue
		}
		if runes := []rune(line); len(runes) > 240 {
			line = string(runes[:240])
		}
		return strings.ReplaceAll(line, `"`, `'`)
	}
	return "Banbot workflow"
}

const skillLangUsage = "skill language: en or cn (default: cn on a Chinese system locale, else en)"

// skillLang validates a --lang value; empty means the system locale's language.
func skillLang(flag string) (string, error) {
	switch flag {
	case "":
		return kb.UserLang(sysx.PrefersChinese()), nil
	case kb.LangCN, kb.LangEN:
		return flag, nil
	}
	return "", fmt.Errorf("--lang must be en or cn, got %q", flag)
}

// installSkills writes the embedded workflows as <dir>/<name>/SKILL.md. Folders
// not created by this command are never overwritten.
func installSkills(out io.Writer, client, dir, scope, project, lang string, uninstall bool) error {
	if dir == "" {
		var err error
		if dir, err = skillsDir(client, scope, project); err != nil {
			return err
		}
	}
	written, kept := 0, 0
	for _, name := range kb.ListSkills() {
		target := filepath.Join(dir, name, "SKILL.md")
		if existing, err := os.ReadFile(target); err == nil && !strings.Contains(string(existing), skillMarker) {
			kept++
			continue
		}
		if uninstall {
			if os.Remove(target) == nil {
				_ = os.Remove(filepath.Dir(target))
				written++
			}
			continue
		}
		body, err := kb.GetSkillIn(lang, name)
		if err != nil {
			return err
		}
		description := kb.SkillDescription(name)
		if lang == kb.LangCN && kb.HasSkillText(lang, name) {
			description = skillDescription(body)
		}
		content := fmt.Sprintf("---\nname: %s\ndescription: \"%s\"\n---\n\n%s\n\n%s\n", name, description, skillMarker, body)
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(target, []byte(content), 0o644); err != nil {
			return err
		}
		written++
	}
	verb := "installed"
	if uninstall {
		verb = "removed"
	}
	fmt.Fprintf(out, "skills: %s %d in %s", verb, written, dir)
	if kept > 0 {
		fmt.Fprintf(out, " (%d existing hand-written skills kept)", kept)
	}
	fmt.Fprintln(out)
	return nil
}

func newMCPSkillsCommand() *cobra.Command {
	root := &cobra.Command{Use: "skills", Short: "install the Banbot Agent Skills for a client"}
	var client, dir, scope, project, lang string
	var uninstall bool
	install := &cobra.Command{Use: "install", Short: "write the built-in Banbot skills into the client's skills directory", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			c, ok := pairing.NormalizeClient(client)
			if !ok {
				return fmt.Errorf("unknown --client")
			}
			if project == "" {
				project = "."
			}
			abs, err := mcpAbsolutePath(project, "--project-dir")
			if err != nil {
				return err
			}
			lang, err = skillLang(lang)
			if err != nil {
				return err
			}
			return installSkills(cmd.ErrOrStderr(), c, dir, scope, abs, lang, uninstall)
		}}
	f := install.Flags()
	f.StringVar(&client, "client", pairing.ClientClaudeCode, "claude-code or codex (others need --dir)")
	f.StringVar(&dir, "dir", "", "skills directory to write")
	f.StringVar(&scope, "scope", "user", "user or project (claude-code)")
	f.StringVar(&project, "project-dir", "", "project directory for project scope")
	f.StringVar(&lang, "lang", "", skillLangUsage)
	f.BoolVar(&uninstall, "uninstall", false, "remove skills installed by this command")
	root.AddCommand(install)
	return root
}
