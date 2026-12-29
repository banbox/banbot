package mcp

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"

	"github.com/banbox/banbot/internal/filelock"
	"github.com/pelletier/go-toml/v2"
	"github.com/spf13/cobra"
)

const (
	mcpMaxConfig = 16 << 20
	mcpTOMLStart = "\n# BEGIN BANBOT MCP\n"
	mcpTOMLEnd   = "# END BANBOT MCP\n"
)

type mcpConfigTarget struct{ root, name string }

func mcpTarget(client, project string) (mcpConfigTarget, error) {
	if client == "claude-code" {
		return mcpConfigTarget{project, ".mcp.json"}, nil
	}
	if client == "codex" && os.Getenv("CODEX_HOME") != "" {
		root, err := mcpAbsolutePath(os.Getenv("CODEX_HOME"), "CODEX_HOME")
		return mcpConfigTarget{root, "config.toml"}, err
	}
	if client == "claude-desktop" && runtime.GOOS == "windows" {
		root, err := mcpAbsolutePath(os.Getenv("APPDATA"), "APPDATA")
		return mcpConfigTarget{root, filepath.Join("Claude", "claude_desktop_config.json")}, err
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return mcpConfigTarget{}, err
	}
	switch client {
	case "codex":
		return mcpConfigTarget{home, filepath.Join(".codex", "config.toml")}, nil
	case "cursor":
		return mcpConfigTarget{home, filepath.Join(".cursor", "mcp.json")}, nil
	case "claude-desktop":
		if runtime.GOOS == "darwin" {
			return mcpConfigTarget{home, filepath.Join("Library", "Application Support", "Claude", "claude_desktop_config.json")}, nil
		}
		return mcpConfigTarget{}, fmt.Errorf("Claude Desktop install is supported on macOS and Windows; use mcp config to print the entry")
	default:
		return mcpConfigTarget{}, fmt.Errorf("unsupported MCP client")
	}
}

func newMCPInstallCommand() *cobra.Command {
	var opts mcpLaunchOptions
	var client string
	var dryRun, apply, uninstall, yes, force, skills bool
	var role, name, mcpURL, tokenEnv, tokenFile, scope, account, lang string
	cmd := &cobra.Command{
		Use: "install", Short: "preview, install or remove the managed Banbot MCP entry", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			apply = apply || yes
			lang, err := skillLang(lang)
			if err != nil {
				return err
			}
			if skills && (role != "" || mcpURL != "" || name != "" || (client != "claude-code" && client != "codex")) {
				return fmt.Errorf("--skills needs --client claude-code or codex without --role, --name or --url; use 'bot mcp skills install' otherwise")
			}
			if role != "" || mcpURL != "" || name != "" {
				return runRemoteInstallCommand(cmd, remoteInstallFlags{client: client, role: role, name: name, url: mcpURL,
					tokenEnv: tokenEnv, tokenFile: tokenFile, scope: scope, account: account, project: opts.project,
					apply: apply, uninstall: uninstall, force: force})
			}
			if client == "auto" {
				return runAutoStdioInstall(cmd, opts, apply, uninstall)
			}
			if err := validateMCPClient(client); err != nil {
				return err
			}
			if apply && cmd.Flags().Changed("dry-run") && dryRun {
				return fmt.Errorf("--apply and --dry-run cannot be combined")
			}
			project, err := opts.projectDir()
			if err != nil {
				return err
			}
			target, err := mcpTarget(client, project)
			if err != nil {
				return err
			}
			var snippet []byte
			if !uninstall {
				entry, err := opts.launch()
				if err != nil {
					return err
				}
				// Claude Code reads .mcp.json from the project, so only a folder the user is in or named gets one.
				if client == "claude-code" && opts.project == "" && entry.Args[2] != project {
					return fmt.Errorf("the strategy project is %s but this command would write .mcp.json into %s; run it from the project or pass --project-dir", entry.Args[2], project)
				}
				snippet, err = entry.Snippet(client)
				if err != nil {
					return err
				}
			}
			preview := !apply
			operation := "install"
			if uninstall {
				operation = "uninstall"
			}
			path := filepath.Join(target.root, target.name)
			backup, changed, err := target.update(client == "codex", preview, snippet, client == "codex" && os.Getenv("CODEX_HOME") != "")
			if err != nil {
				return err
			}
			out := cmd.ErrOrStderr()
			switch {
			case !changed:
				_, err = fmt.Fprintf(out, "No change needed for %s\n", path)
			case preview:
				_, err = fmt.Fprintf(out, "Dry run: would %s Banbot MCP in %s\n", operation, path)
			default:
				_, err = fmt.Fprintf(out, "Banbot MCP %s complete in %s\n", operation, path)
			}
			if err == nil && backup != "" {
				_, err = fmt.Fprintf(out, "Backup: %s\n", filepath.Join(target.root, backup))
			}
			if err == nil && skills {
				scope := ""
				if client == "claude-code" {
					scope = "project"
				}
				if preview {
					var dir string
					if dir, err = skillsDir(client, scope, project); err == nil {
						_, err = fmt.Fprintf(out, "Dry run: would %s the Banbot skills in %s\n", operation, dir)
					}
				} else {
					err = installSkills(out, client, "", scope, project, lang, uninstall)
				}
			}
			if err == nil && preview && snippet != nil {
				_, err = cmd.OutOrStdout().Write(snippet)
			}
			return err
		},
	}
	opts.bind(cmd)
	flags := cmd.Flags()
	flags.StringVar(&client, "client", "", "claude-code, codex, cursor, claude-desktop, vscode, gemini, windsurf, generic or auto")
	flags.BoolVar(&yes, "yes", false, "same as --apply (never prompts)")
	flags.StringVar(&role, "role", "", "remote HTTP entry: research, live or fleet (see also --url)")
	flags.StringVar(&name, "name", "", "remote HTTP entry: robot name for live (entry banbot-live-NAME)")
	flags.StringVar(&mcpURL, "url", "", "remote HTTP entry: MCP endpoint URL")
	flags.StringVar(&tokenEnv, "token-env", "", "remote HTTP entry: environment variable holding the token (preferred)")
	flags.StringVar(&tokenFile, "token-file", "", "remote HTTP entry: file holding the token (written into the client config)")
	flags.StringVar(&scope, "scope", "", "remote HTTP entry: user or project")
	flags.StringVar(&account, "account", "", "remote HTTP entry: live account sent as X-Account")
	flags.BoolVar(&force, "force", false, "remote HTTP entry: allow a plaintext token in a project-level config")
	flags.BoolVar(&dryRun, "dry-run", true, "preview without modifying files")
	flags.BoolVar(&apply, "apply", false, "apply changes after backing up any existing config")
	flags.BoolVar(&uninstall, "uninstall", false, "remove the managed Banbot entry")
	flags.StringVar(&lang, "lang", "", skillLangUsage)
	flags.BoolVar(&skills, "skills", false, "also install the Banbot Agent Skills (claude-code: into the project; codex: into the user directory)")
	return cmd
}

func (target mcpConfigTarget) update(isTOML, preview bool, snippet []byte, createRoot bool) (backup string, changed bool, err error) {
	edit := editMCPJSON
	if isTOML {
		edit = editMCPTOML
	}
	return target.updateWith(func(existing []byte) ([]byte, error) { return edit(existing, snippet) }, preview, snippet != nil, createRoot)
}

// updateWith applies edit to the client config under the same safety rules as
// update (symlink refusal, lock file, backup, atomic replace, 0600). install is
// false for removals, which never create missing files or directories.
func (target mcpConfigTarget) updateWith(edit func(existing []byte) ([]byte, error), preview, install, createRoot bool) (backup string, changed bool, err error) {
	root, err := openMCPConfigRoot(target.root)
	if errors.Is(err, os.ErrNotExist) {
		if !install {
			return "", false, nil
		}
		if preview && createRoot {
			return "", true, nil
		}
		if createRoot && !preview {
			if err := os.MkdirAll(target.root, 0700); err != nil {
				return "", false, err
			}
			root, err = openMCPConfigRoot(target.root)
		}
	}
	if err != nil {
		return "", false, err
	}
	defer root.Close()

	name := filepath.Base(target.name)
	// Pin each client-owned directory before opening or creating files in it.
	for dir := range strings.SplitSeq(filepath.Dir(target.name), string(filepath.Separator)) {
		if dir == "." {
			continue
		}
		child, err := openMCPConfigDir(root, dir, !preview && install)
		if errors.Is(err, os.ErrNotExist) {
			return "", install, nil
		}
		if err != nil {
			return "", false, err
		}
		defer child.Close()
		root = child
	}
	dir, err := root.Open(".")
	if err != nil {
		return "", false, err
	}
	defer dir.Close()
	existing, err := readMCPConfig(root, dir, name)
	if err != nil {
		return "", false, err
	}
	if !preview {
		if !install && existing == nil {
			return "", false, nil
		}
		release, err := lockMCPConfig(root, name+".banbot.lock")
		if err != nil {
			return "", false, err
		}
		defer release()
		existing, err = readMCPConfig(root, dir, name)
		if err != nil {
			return "", false, err
		}
	}
	next, err := edit(existing)
	if err != nil || bytes.Equal(existing, next) {
		return "", false, err
	}
	if preview {
		return "", true, nil
	}

	temp := ".banbot-mcp-" + rand.Text() + ".tmp"
	if err := writeMCPConfig(root, temp, next); err != nil {
		return "", false, err
	}
	defer root.Remove(temp)
	current, err := readMCPConfig(root, dir, name)
	if err != nil {
		return "", false, err
	}
	if (current == nil) != (existing == nil) || !bytes.Equal(current, existing) {
		return "", false, fmt.Errorf("client config changed during installation; retry")
	}
	if existing != nil {
		backup = name + ".banbot-" + rand.Text() + ".bak"
		if err := writeMCPConfig(root, backup, existing); err != nil {
			return "", false, err
		}
	}
	if err := root.Rename(temp, name); err != nil {
		return "", false, fmt.Errorf("replace client config: %w", err)
	}
	if backup != "" {
		backup = filepath.Join(filepath.Dir(target.name), backup)
	}
	return backup, true, nil
}

func openMCPConfigRoot(path string) (*os.Root, error) {
	return openCheckedMCPDir(os.Lstat, os.OpenRoot, path)
}

func openMCPConfigDir(root *os.Root, name string, create bool) (*os.Root, error) {
	child, err := openCheckedMCPDir(root.Lstat, root.OpenRoot, name)
	if create && errors.Is(err, os.ErrNotExist) {
		if err := root.Mkdir(name, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		return openCheckedMCPDir(root.Lstat, root.OpenRoot, name)
	}
	return child, err
}

func openCheckedMCPDir(lstat func(string) (os.FileInfo, error), open func(string) (*os.Root, error), name string) (*os.Root, error) {
	info, err := lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("client config directory must be a directory without a symlink")
	}
	dir, err := open(name)
	if err != nil {
		return nil, err
	}
	opened, statErr := dir.Stat(".")
	current, pathErr := lstat(name)
	if statErr != nil || pathErr != nil || !os.SameFile(info, opened) || !current.IsDir() || !os.SameFile(info, current) {
		dir.Close()
		return nil, fmt.Errorf("client config directory changed during installation; retry")
	}
	return dir, nil
}

func readMCPConfig(root *os.Root, dir *os.File, name string) ([]byte, error) {
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("client config must be a regular file without a symlink")
	}
	file, err := openMCPConfigFile(root, dir, name)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	opened, statErr := file.Stat()
	current, pathErr := root.Lstat(name)
	if statErr != nil || pathErr != nil || !opened.Mode().IsRegular() || !current.Mode().IsRegular() ||
		!os.SameFile(info, opened) || !os.SameFile(info, current) {
		return nil, fmt.Errorf("client config changed during installation; retry")
	}
	raw, err := io.ReadAll(io.LimitReader(file, mcpMaxConfig+1))
	if err == nil && len(raw) > mcpMaxConfig {
		err = fmt.Errorf("client config exceeds 16 MiB")
	}
	return raw, err
}

// lockMCPConfig serializes installations into one client config. A killed installation leaves the file behind but not
// the lock.
func lockMCPConfig(root *os.Root, name string) (func(), error) {
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err = filelock.TryLock(file); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("client config is locked by another Banbot installation: %w", err)
	}
	// the holder removes the file before it lets go: a lock on a removed file holds nothing
	held, herr := file.Stat()
	current, cerr := root.Stat(name)
	if herr != nil || cerr != nil || !os.SameFile(held, current) {
		_ = file.Close()
		return nil, errors.New("client config is locked by another Banbot installation")
	}
	return func() {
		_ = root.Remove(name)
		_ = file.Close()
	}, nil
}

func writeMCPConfig(root *os.Root, name string, data []byte) error {
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		_ = root.Remove(name)
	}
	return err
}

func mcpJSONObject(raw []byte) (map[string]json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	opening, err := decoder.Token()
	if err != nil || opening != json.Delim('{') {
		return nil, fmt.Errorf("client config must contain a JSON object")
	}
	object := make(map[string]json.RawMessage)
	for decoder.More() {
		token, err := decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok || object[key] != nil {
			return nil, fmt.Errorf("client config contains invalid or duplicate JSON keys")
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, fmt.Errorf("client config contains invalid JSON")
		}
		object[key] = value
	}
	if _, err := decoder.Token(); err != nil {
		return nil, fmt.Errorf("client config contains invalid JSON")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, fmt.Errorf("client config contains trailing JSON")
	}
	return object, nil
}

func editMCPJSON(existing, snippet []byte) ([]byte, error) {
	config, servers := map[string]json.RawMessage{}, map[string]json.RawMessage{}
	var err error
	if existing != nil {
		if config, err = mcpJSONObject(existing); err != nil {
			return nil, err
		}
		if raw, found := config["mcpServers"]; found {
			if servers, err = mcpJSONObject(raw); err != nil {
				return nil, err
			}
		}
	}
	prior := servers["banbot"]
	var prev mcpClientEntry
	if prior == nil && snippet == nil {
		return existing, nil
	}
	if prior != nil {
		object, objectErr := mcpJSONObject(prior)
		env, envErr := mcpJSONObject(object["env"])
		if objectErr != nil || envErr != nil || len(object) != 3 || len(env) != 1 ||
			json.Unmarshal(prior, &prev) != nil || prev.Env[mcpManagedEnv] != "1" ||
			prev.Command == "" || len(prev.Args) == 0 || prev.Args[0] != "mcp" {
			return nil, fmt.Errorf("existing JSON server banbot is unmanaged or customized")
		}
	}
	if snippet == nil {
		delete(servers, "banbot")
	} else {
		var next struct{ MCPServers map[string]mcpClientEntry }
		if err := json.Unmarshal(snippet, &next); err != nil {
			return nil, err
		}
		entry := next.MCPServers["banbot"]
		if reflect.DeepEqual(prev, entry) {
			return existing, nil
		}
		raw, err := json.Marshal(entry)
		if err != nil {
			return nil, err
		}
		servers["banbot"] = raw
	}
	config["mcpServers"], err = json.Marshal(servers)
	if err != nil {
		return nil, err
	}
	raw, err := json.MarshalIndent(config, "", "  ")
	return append(raw, '\n'), err
}

func editMCPTOML(existing, snippet []byte) ([]byte, error) {
	parse := func(raw []byte) (map[string]any, error) {
		out := make(map[string]any)
		if err := toml.Unmarshal(raw, &out); err != nil {
			return nil, fmt.Errorf("Codex config is invalid TOML")
		}
		return out, nil
	}
	config, err := parse(existing)
	if err != nil {
		return nil, err
	}
	servers, _ := config["mcp_servers"].(map[string]any)
	prior, present := servers["banbot"]
	base := existing
	if present {
		start := bytes.Index(existing, []byte(mcpTOMLStart))
		end := bytes.Index(existing, []byte(mcpTOMLEnd))
		entry, _ := prior.(map[string]any)
		env, _ := entry["env"].(map[string]any)
		if start < 0 || end < start || strings.Count(string(existing), mcpTOMLStart) != 1 ||
			strings.Count(string(existing), mcpTOMLEnd) != 1 || len(entry) != 3 ||
			len(env) != 1 || env[mcpManagedEnv] != "1" {
			return nil, fmt.Errorf("existing Codex server banbot is unmanaged or customized")
		}
		end += len(mcpTOMLEnd)
		if snippet != nil && bytes.Equal(existing[start:end], mcpTOMLBlock(snippet)) {
			return existing, nil
		}
		base = bytes.Join([][]byte{existing[:start], existing[end:]}, nil)
		delete(servers, "banbot")
		if len(servers) == 0 {
			delete(config, "mcp_servers")
		}
	}
	if snippet == nil && !present {
		return existing, nil
	}
	baseConfig, err := parse(base)
	if empty, ok := config["mcp_servers"].(map[string]any); ok && len(empty) == 0 {
		delete(config, "mcp_servers")
	}
	if empty, ok := baseConfig["mcp_servers"].(map[string]any); ok && len(empty) == 0 {
		delete(baseConfig, "mcp_servers")
	}
	// Removing the marked block must not reparent or remove unrelated options.
	if err != nil || !reflect.DeepEqual(baseConfig, config) {
		return nil, fmt.Errorf("Codex managed block overlaps other settings")
	}
	if snippet == nil {
		return base, nil
	}
	next := bytes.Join([][]byte{base, mcpTOMLBlock(snippet)}, nil)
	if _, err := parse(next); err != nil {
		return nil, fmt.Errorf("cannot append the managed entry to this Codex config")
	}
	return next, nil
}

func mcpTOMLBlock(snippet []byte) []byte {
	return bytes.Join([][]byte{[]byte(mcpTOMLStart), snippet, []byte(mcpTOMLEnd)}, nil)
}
