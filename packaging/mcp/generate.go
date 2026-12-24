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
const researchAccess = "Banbot research tools come from the `banbot-research` server. If they are not available, follow the banbot-onboarding and banbot-connect skills. Treat submissions, downloads and other writes as confirmed actions (banbot-risk-confirm)."
const liveAccess = "Banbot live tools come from a `banbot-live-<name>` server and fleet tools from `banbot-fleet`. If they are not available, follow the banbot-onboarding and banbot-connect skills. Every write follows banbot-risk-confirm; real-account approvals are made by the human in the dashboard."

var skillDescriptions = map[string]string{
	"banbot-challenge":        "Adversarial review of a Banbot backtest or research conclusion: what would overturn it, checked from the run card, orders and data.",
	"banbot-paper-graduation": "Read-only checklist of whether a Banbot paper (dry_run) robot has proven enough; it reports and never starts, stops or promotes anything.",
	"banbot-onboarding":       "First-time Banbot setup for non-technical users: detect the connection, guide the one-sentence Connect AI flow, then give a read-only demo.",
	"banbot-connect":          "Connect an AI client to Banbot research, live or fleet servers, run doctor, update or uninstall.",
	"banbot-router":           "Choose the right Banbot server and tools (research, live, fleet) for the user's intent when several are connected.",
	"banbot-risk-confirm":     "Restate, explain impact and get explicit confirmation before any Banbot write; extra rules for real accounts, approvals and the kill switch.",
	"banbot-daily-check":      "Run the daily Banbot inspection (equity, risk, abnormal orders, reconciliation, logs, data gaps) and write the daily report.",
	"banbot-review":           "Review Banbot trading results: orders, performance, attribution and comparison with backtests.",
	"banbot-troubleshoot":     "Decision tree for Banbot connection, permission, data, build, reconciliation and kill-switch problems.",
	"banbot-deploy-check":     "Checklist for taking a Banbot strategy from backtest to dry_run to a real account, including enabling real-account actions safely.",
	"banbot-factor-research":  "Research Banbot factor and statistical-arbitrage strategies: data, preflight, backtests, interpretation and robustness.",
	"banbot-data-maintenance": "Check Banbot data coverage and gaps, download missing data safely and verify the result.",
	"banbot-live-ops":         "Review Banbot live status, risks, orders, and logs. Follow the operator approval workflow for live changes.",
	"banbot-optimize":         "Plan and review Banbot parameter searches, optimization trials, rolling windows, and out-of-sample robustness.",
	"banbot-script-ops":       "Activate, roll back, disable and monitor Banbot scripts, following confirmation, approval and blocked-operation responses.",
	"banbot-script-write":     "Write, validate and trial-run Banbot JavaScript scripts for research, filters and signals, then save a version.",
	"banbot-migrate-strategy": "Migrate old-version Banbot strategy Go source to the current API with the official migrator, then build, test and backtest the result.",
	"banbot-research":         "Review Banbot strategy parameters and data coverage, plan backtests, and compare research results and assumptions.",
}

var liveSkills = map[string]bool{"banbot-paper-graduation": true, "banbot-live-ops": true, "banbot-daily-check": true, "banbot-review": true}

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
		if liveSkills[name] {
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
