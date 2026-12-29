// Package research distributes the local time-series strategy research workflow.
package research

import (
	"crypto/sha256"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/kb"
	"gopkg.in/yaml.v3"
)

const Skill = "strategy-research"

//go:embed strategy-research/SKILL.md strategy-research/SKILL_cn.md strategy-research/references/*.md
//go:embed strategy-research/scripts/verify_fills.py strategy-research/scripts/coverage.py strategy-research/scripts/random_entry_baseline.py
//go:embed strategy-research/scripts/run_io.py strategy-research/scripts/mcp_stdio.py
//go:embed workspace/main.go.txt workspace/strategy.go.txt workspace/build.sh
var assets embed.FS

// References returns the available Markdown reference filenames in order.
func References() []string {
	entries, _ := fs.ReadDir(assets, path.Join(Skill, "references"))
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && path.Ext(entry.Name()) == ".md" && !strings.HasSuffix(entry.Name(), cnSuffix) {
			names = append(names, entry.Name())
		}
	}
	return names
}

// Markdown files are English; a Chinese translation sits next to each as <name>_cn.md.
const cnSuffix = "_" + kb.LangCN + ".md"

// localized returns the embedded file serving name in lang, falling back to the English file.
func localized(lang, name string) string {
	if lang == kb.LangCN && path.Ext(name) == ".md" {
		cn := strings.TrimSuffix(name, ".md") + cnSuffix
		if _, err := fs.Stat(assets, cn); err == nil {
			return cn
		}
	}
	return name
}

func checkLang(lang string) error {
	if lang != "" && lang != kb.LangCN && lang != kb.LangEN {
		return fmt.Errorf("unsupported lang %q, want cn or en", lang)
	}
	return nil
}

// Guide returns the workflow or one named reference in English.
func Guide(reference string) (string, error) { return GuideIn(kb.LangEN, reference) }

// GuideIn returns the workflow or one named reference in the given language ("cn" or "en"; empty means "en").
func GuideIn(lang, reference string) (string, error) {
	if err := checkLang(lang); err != nil {
		return "", err
	}
	file := path.Join(Skill, "SKILL.md")
	if reference != "" {
		if path.Base(reference) != reference || path.Ext(reference) != ".md" || strings.HasSuffix(reference, cnSuffix) {
			return "", fmt.Errorf("expected a reference filename ending in .md")
		}
		file = path.Join(Skill, "references", reference)
	}
	data, err := assets.ReadFile(localized(lang, file))
	return string(data), err
}

// Install publishes a new English skill directory under dir.
func Install(dir string) error { return InstallIn(kb.LangEN, dir) }

// InstallIn publishes a new skill directory under dir in the given language. File names are the same in every
// language.
func InstallIn(lang, dir string) error {
	if err := checkLang(lang); err != nil {
		return err
	}
	return publishDir(filepath.Join(dir, Skill), func(root string) error {
		return fs.WalkDir(assets, Skill, func(name string, entry fs.DirEntry, err error) error {
			if err != nil || name == Skill || strings.HasSuffix(name, cnSuffix) {
				return err
			}
			target := filepath.Join(root, name[len(Skill)+1:])
			if entry.IsDir() {
				return os.Mkdir(target, 0755)
			}
			data, err := assets.ReadFile(localized(lang, name))
			if err != nil {
				return err
			}
			return os.WriteFile(target, data, 0644)
		})
	})
}

func fileSHA256(name string) (string, error) {
	file, err := os.Open(name)
	if err != nil {
		return "", err
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", hash.Sum(nil)), nil
}

func skillSHA256(root string) (string, error) {
	hash := sha256.New()
	err := fs.WalkDir(os.DirFS(root), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		sum, err := fileSHA256(filepath.Join(root, filepath.FromSlash(name)))
		if err == nil {
			fmt.Fprintf(hash, "%s\x00%s\n", name, sum)
		}
		return err
	})
	return fmt.Sprintf("%x", hash.Sum(nil)), err
}

type InitOptions struct {
	Source, Dir, Config, Markets, BanbotSource string
	ID                                         string
	Protocol                                   *Protocol
	Lang                                       string // language of the workspace skill: "en" (default) or "cn"
}

// Init freezes the source and market rules in a private strategy project.
func Init(opts InitOptions) error {
	source, err := os.ReadFile(opts.Source)
	if err != nil {
		return err
	}
	markets, err := os.ReadFile(opts.Markets)
	if err != nil {
		return err
	}
	cfg, err := os.ReadFile(opts.Config)
	if err != nil {
		return err
	}
	return InitContents(opts, filepath.Base(opts.Source), source, cfg, markets)
}

// InitContents freezes inline inputs in a private workspace.
func InitContents(opts InitOptions, sourceName string, source, rawConfig, markets []byte) error {
	if len(source) == 0 || sourceName == "" {
		return fmt.Errorf("strategy source and source name are required")
	}
	var snapshot struct {
		Markets map[string]json.RawMessage
	}
	if err := json.Unmarshal(markets, &snapshot); err != nil || len(snapshot.Markets) == 0 {
		return fmt.Errorf("expected a Banbot market snapshot with a nonempty markets object")
	}
	marketSum := fmt.Sprintf("%x", sha256.Sum256(markets))
	cfg, err := researchConfig(rawConfig, marketSum)
	if err != nil {
		return err
	}
	dir, err := filepath.Abs(opts.Dir)
	if err != nil {
		return err
	}
	if opts.ID == "" {
		opts.ID = filepath.Base(dir)
	}
	module := "module strategy.local/research\n\n" +
		"go 1.26.0\n\nrequire github.com/banbox/banbot " + core.Version + "\n"
	if opts.BanbotSource != "" {
		local, err := filepath.Abs(opts.BanbotSource)
		if err != nil {
			return err
		}
		if _, err := os.Stat(filepath.Join(local, "go.mod")); err != nil {
			return err
		}
		module += "\nreplace github.com/banbox/banbot => " + strconv.Quote(local) + "\n"
	}
	protocol, _ := Preset("default")
	if opts.Protocol != nil {
		protocol = *opts.Protocol
	}
	if err := protocol.validate(); err != nil {
		return err
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	// On Linux this path continues to identify the running binary after a rename.
	if runtime.GOOS == "linux" {
		if _, err := os.Stat("/proc/self/exe"); err == nil {
			executable = "/proc/self/exe"
		}
	}
	return publishDir(dir, func(root string) error {
		workspace := filepath.Join(root, "workspace")
		if err := os.MkdirAll(filepath.Join(workspace, "data"), 0700); err != nil {
			return err
		}
		files := map[string][]byte{
			"source.md": source, "workspace/data/markets.json": markets,
			"workspace/data/config.yml": cfg, "workspace/go.mod": []byte(module),
		}
		for _, name := range []string{"main.go", "strategy.go", "build.sh"} {
			template := name
			if name != "build.sh" {
				template += ".txt"
			}
			data, err := assets.ReadFile("workspace/" + template)
			if err != nil {
				return err
			}
			files["workspace/"+name] = data
		}
		for name, value := range files {
			mode := fs.FileMode(0600)
			switch name {
			case "workspace/build.sh":
				mode = 0700
			case "source.md", "workspace/data/markets.json":
				mode = 0400
			}
			if err := os.WriteFile(filepath.Join(root, name), value, mode); err != nil {
				return err
			}
		}
		manifest := map[string]any{
			"schema_version": runSchemaVersion, "strategy_research": 1, "run_id": opts.ID, "mode": protocol.Preset,
			"candidate": map[string]string{"key": opts.ID}, "source_name": filepath.Base(sourceName),
			"source_sha256": fmt.Sprintf("%x", sha256.Sum256(source)), "banbot_version": core.Version,
			"market_sha256_at_creation": marketSum,
		}
		if err := writeJSON(root, "protocol.json", ProtocolState{1, protocol, []ProtocolRevision{}, protocolDeviations(protocol)}); err != nil {
			return err
		}
		skillDir := filepath.Join(workspace, ".agents", "skills")
		if err := InstallIn(opts.Lang, skillDir); err != nil {
			return err
		}
		binarySum, err := fileSHA256(executable)
		if err != nil {
			return fmt.Errorf("hash research initializer: %w", err)
		}
		skillSum, err := skillSHA256(filepath.Join(skillDir, Skill))
		if err != nil {
			return fmt.Errorf("hash installed research skill: %w", err)
		}
		manifest["research_snapshot"] = map[string]string{
			"init_binary_sha256": binarySum, "skill_tree_sha256": skillSum,
		}
		if err := writeJSON(root, "run.json", manifest); err != nil {
			return err
		}
		states := make(map[string]map[string]string)
		for _, stage := range stages {
			states[stage] = map[string]string{"status": "pending"}
		}
		return writeJSON(root, "stages.json", map[string]any{
			"schema_version": 1, "stages": states, "history": []any{},
		})
	})
}

func researchConfig(data []byte, marketSum string) ([]byte, error) {
	var cfg map[string]any
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}
	db, _ := cfg["database"].(map[string]any)
	markets, _ := cfg["markets"].(map[string]any)
	if len(db) == 0 || len(markets) == 0 || cfg["include"] != nil {
		return nil, fmt.Errorf("provide a self-contained research YAML with database and markets")
	}
	// every venue the markets read is frozen to the recorded market table
	venues, _ := cfg["venues"].(map[string]any)
	if venues == nil {
		venues = make(map[string]any)
		cfg["venues"] = venues
	}
	for label, raw := range markets {
		market, _ := raw.(map[string]any)
		found := false
		for _, key := range []string{"venue", "data", "broker"} {
			venue, _ := market[key].(string)
			if venue == "" {
				continue
			}
			found = true
			options, _ := venues[venue].(map[string]any)
			if options == nil {
				options = make(map[string]any)
				venues[venue] = options
			}
			options["market_snapshot"], options["market_snapshot_sha256"] = "@markets.json", marketSum
		}
		if !found {
			return nil, fmt.Errorf("markets.%s names no venue", label)
		}
	}
	db["auto_create"] = false
	cfg["env"], cfg["display_timezone"] = "dry_run", "UTC"
	cfg["bt_strict"], cfg["bt_no_kline_download"], cfg["bt_record_signals"] = true, true, true
	return yaml.Marshal(cfg)
}

func writeJSON(root, name string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(root, name), append(data, '\n'), 0600)
}

func publishDir(dest string, populate func(string) error) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0755); err != nil {
		return err
	}
	if _, err := os.Lstat(dest); !os.IsNotExist(err) {
		if err != nil {
			return err
		}
		return fmt.Errorf("%s: %w", dest, os.ErrExist)
	}
	staging, err := os.MkdirTemp(filepath.Dir(dest), ".strategy-research-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(staging)
	if err := populate(staging); err != nil {
		return err
	}
	return os.Rename(staging, dest)
}
