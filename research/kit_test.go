package research

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
)

func TestInitWorkspace(t *testing.T) {
	dir := t.TempDir()
	input := func(name, contents string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	opts := InitOptions{
		Source: input("external.pine", "// strategy"), Dir: filepath.Join(dir, "run"),
		Config:  input("local.yml", "env: prod\ndatabase: {auto_create: true, url: local}\nmarkets: {crypto: {venue: binance}}\n"),
		Markets: input("snapshot.json", `{"markets":{"BTC/USDT:USDT":{}}}`),
	}
	if err := Init(opts); err != nil {
		t.Fatal(err)
	}
	read := func(name string) string {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(opts.Dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	rootMod, err := os.ReadFile("../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	goDirective := regexp.MustCompile(`(?m)^go[ \t]+([^ \t\r\n]+)`)
	rootGo := goDirective.FindSubmatch(rootMod)
	workspaceGo := goDirective.FindStringSubmatch(read("workspace/go.mod"))
	if rootGo == nil || workspaceGo == nil || string(rootGo[1]) != workspaceGo[1] {
		t.Fatalf("go directive differs: repository %q, generated workspace %q", rootGo, workspaceGo)
	}
	var manifest map[string]any
	if err := json.Unmarshal([]byte(read("run.json")), &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest["schema_version"] != float64(runSchemaVersion) || manifest["mode"] != "default" ||
		manifest["banbot_version"] != core.Version || manifest["run_id"] != "run" || read("source.md") != "// strategy" {
		t.Fatalf("unexpected manifest: %v", manifest)
	}
	run, err := OpenRun(opts.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	if state, err := run.Protocol(); err != nil || state.Protocol.Preset != "default" {
		t.Fatalf("unexpected protocol: %+v, %v", state, err)
	}
	cfg := read("workspace/data/config.yml")
	for _, required := range []string{"env: dry_run", "auto_create: false", "bt_strict: true",
		"bt_no_kline_download: true", "bt_record_signals: true", "market_snapshot_sha256: " + manifest["market_sha256_at_creation"].(string)} {
		if !strings.Contains(cfg, required) {
			t.Errorf("missing %q in %s", required, cfg)
		}
	}
	for _, path := range []string{"SKILL.md", "references/report-template.md"} {
		read(filepath.Join("workspace", ".agents", "skills", Skill, path))
	}
	skill := filepath.Join(opts.Dir, "workspace", ".agents", "skills", Skill)
	for _, check := range []struct {
		dir  string
		want []string
	}{
		{skill, []string{"SKILL.md", "references", "scripts"}},
		{filepath.Join(skill, "scripts"), []string{
			"coverage.py", "mcp_stdio.py", "random_entry_baseline.py", "run_io.py", "verify_fills.py",
		}},
	} {
		entries, err := os.ReadDir(check.dir)
		if err != nil {
			t.Fatal(err)
		}
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		if !slices.Equal(names, check.want) {
			t.Errorf("%s contains %v, want %v", check.dir, names, check.want)
		}
	}
	if err := Init(opts); !errors.Is(err, os.ErrExist) {
		t.Fatalf("duplicate init: %v", err)
	}
}

func TestGuideReferences(t *testing.T) {
	references := References()
	if len(references) == 0 || !slices.IsSorted(references) {
		t.Fatalf("expected sorted references, got %v", references)
	}
	for _, name := range append([]string{""}, references...) {
		if guide, err := Guide(name); err != nil || guide == "" {
			t.Errorf("Guide(%q) returned empty or failed: %v", name, err)
		}
	}
	for _, name := range []string{"../SKILL.md", "missing.md", "scripts/coverage.py"} {
		if _, err := Guide(name); err == nil {
			t.Errorf("Guide accepted %q", name)
		}
	}
}

func TestSkillLanguages(t *testing.T) {
	heading := map[string]string{"en": "# Fill and delivery verification", "cn": "# 成交与交付核查"}
	for lang, want := range heading {
		if guide, err := GuideIn(lang, "audit.md"); err != nil || !strings.HasPrefix(guide, want) {
			t.Errorf("GuideIn(%q) = %.60q, %v", lang, guide, err)
		}
		dir := t.TempDir()
		if err := InstallIn(lang, dir); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(dir, Skill, "references", "audit.md"))
		if err != nil || !strings.HasPrefix(string(data), want) {
			t.Errorf("installed %s audit.md: %.60q, %v", lang, data, err)
		}
		if found, _ := filepath.Glob(filepath.Join(dir, Skill, "*", "*_cn.md")); len(found) > 0 {
			t.Errorf("%s install carries suffixed files: %v", lang, found)
		}
	}
	for _, args := range [][2]string{{"fr", ""}, {"cn", "audit_cn.md"}} {
		if _, err := GuideIn(args[0], args[1]); err == nil {
			t.Errorf("GuideIn(%q, %q) accepted", args[0], args[1])
		}
	}
}

func TestPythonTools(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is unavailable")
	}
	version, err := exec.CommandContext(t.Context(), python, "--version").CombinedOutput()
	if err != nil {
		t.Fatalf("python3 --version: %v\n%s", err, version)
	}
	var major, minor int
	if _, err := fmt.Sscanf(string(version), "Python %d.%d", &major, &minor); err != nil {
		t.Fatalf("could not parse python3 version %q: %v", version, err)
	}
	if major < 3 || (major == 3 && minor < 11) {
		t.Skipf("requires Python 3.11+, found %s", strings.TrimSpace(string(version)))
	}
	cmd := exec.CommandContext(t.Context(), python, "-B", "-m", "unittest", "discover", "-s", "strategy-research/tests")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Python tools tests failed: %v\n%s", err, output)
	}
}
