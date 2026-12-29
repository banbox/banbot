package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/pelletier/go-toml/v2"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

// Remote (Streamable HTTP) MCP entries: banbot-research, banbot-live-<name> and
// banbot-fleet. They are installed by `bot mcp connect` and
// `bot mcp install --role/--url`, and are separate from the legacy stdio
// entry named `banbot`.

const (
	defaultResearchBase = "http://127.0.0.1:8001"
	placeholderToken    = "<token: written only with --apply>"
)

// mcpHome is the private directory for tokens and connection records.
func mcpHome() (string, error) {
	if dir := os.Getenv("BANBOT_MCP_HOME"); dir != "" {
		return dir, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".banbot", "mcp"), nil
}

func writePrivateFile(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + "." + fmt.Sprint(os.Getpid()) + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Chmod(path, 0o600)
}

// connectionRecord remembers what `connect` wrote so doctor/uninstall can find
// the endpoint and credential without parsing every client's format. It never
// holds the token itself.
type connectionRecord struct {
	Name      string    `json:"name"`
	URL       string    `json:"url"`
	Role      string    `json:"role"`
	Level     string    `json:"level"`
	Account   string    `json:"account,omitempty"`
	Client    string    `json:"client"`
	TokenEnv  string    `json:"token_env,omitempty"`
	TokenFile string    `json:"token_file,omitempty"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
}

func connectionPath(name string) (string, error) {
	home, err := mcpHome()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, "connections", name+".json"), nil
}

func loadConnection(name string) (connectionRecord, error) {
	var rec connectionRecord
	path, err := connectionPath(name)
	if err != nil {
		return rec, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return rec, fmt.Errorf("no saved connection %q; run `bot mcp connect <code>` first or pass --url", name)
	}
	return rec, json.Unmarshal(raw, &rec)
}

func saveConnection(rec connectionRecord) error {
	path, err := connectionPath(rec.Name)
	if err != nil {
		return err
	}
	raw, _ := json.MarshalIndent(rec, "", "  ")
	return writePrivateFile(path, append(raw, '\n'))
}

/* ------------------------------ client targets ------------------------------ */

// remoteClients are the clients with a file-based remote configuration.
var remoteClients = []string{pairing.ClientClaudeCode, pairing.ClientCodex, pairing.ClientCursor,
	pairing.ClientClaudeDesktop, pairing.ClientVSCode, pairing.ClientGeminiCLI, pairing.ClientWindsurf}

func remoteTargetFor(client, scope, project string) (target mcpConfigTarget, isTOML bool, err error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return target, false, err
	}
	if scope == "" {
		scope = "user"
		if client == pairing.ClientVSCode {
			scope = "project"
		}
	}
	if scope != "user" && scope != "project" {
		return target, false, fmt.Errorf("--scope must be user or project")
	}
	pick := func(userRoot, userName, projRoot, projName string) (mcpConfigTarget, bool, error) {
		if scope == "project" {
			if projName == "" {
				return target, false, fmt.Errorf("%s has no project-level MCP configuration; use --scope user", client)
			}
			return mcpConfigTarget{projRoot, projName}, false, nil
		}
		if userName == "" {
			return target, false, fmt.Errorf("%s only supports project-level MCP configuration; use --scope project", client)
		}
		return mcpConfigTarget{userRoot, userName}, false, nil
	}
	switch client {
	case pairing.ClientClaudeCode:
		return pick(home, ".claude.json", project, ".mcp.json")
	case pairing.ClientCursor:
		return pick(home, filepath.Join(".cursor", "mcp.json"), project, filepath.Join(".cursor", "mcp.json"))
	case pairing.ClientVSCode:
		return pick(home, "", project, filepath.Join(".vscode", "mcp.json"))
	case pairing.ClientGeminiCLI:
		return pick(home, filepath.Join(".gemini", "settings.json"), project, filepath.Join(".gemini", "settings.json"))
	case pairing.ClientWindsurf:
		return pick(home, filepath.Join(".codeium", "windsurf", "mcp_config.json"), project, "")
	case pairing.ClientCodex:
		if scope == "project" {
			return target, false, fmt.Errorf("codex has no project-level MCP configuration; use --scope user")
		}
		t, err := mcpTarget(client, project)
		return t, true, err
	case pairing.ClientClaudeDesktop:
		t, err := mcpTarget(client, project)
		return t, false, err
	}
	return target, false, fmt.Errorf("unsupported MCP client %q", client)
}

// detectClients lists clients that appear to be installed on this machine.
func detectClients(project string) []string {
	home, _ := os.UserHomeDir()
	has := func(parts ...string) bool {
		_, err := os.Stat(filepath.Join(append([]string{home}, parts...)...))
		return err == nil
	}
	onPath := func(name string) bool { _, err := exec.LookPath(name); return err == nil }
	var out []string
	add := func(ok bool, name string) {
		if ok {
			out = append(out, name)
		}
	}
	add(onPath("claude") || has(".claude"), pairing.ClientClaudeCode)
	add(onPath("codex") || has(".codex") || os.Getenv("CODEX_HOME") != "", pairing.ClientCodex)
	add(has(".cursor"), pairing.ClientCursor)
	add(has("Library", "Application Support", "Claude") || has("AppData", "Roaming", "Claude") ||
		(os.Getenv("APPDATA") != "" && func() bool { _, err := os.Stat(filepath.Join(os.Getenv("APPDATA"), "Claude")); return err == nil }()), pairing.ClientClaudeDesktop)
	_, vscodeDir := os.Stat(filepath.Join(project, ".vscode"))
	add(onPath("code") || vscodeDir == nil, pairing.ClientVSCode)
	add(onPath("gemini") || has(".gemini"), pairing.ClientGeminiCLI)
	add(has(".codeium", "windsurf"), pairing.ClientWindsurf)
	return out
}

/* ------------------------------- config editing ------------------------------ */

func jsonDeepEqual(a, b json.RawMessage) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}

// editRemoteJSON adds, replaces (idempotently) or removes one named server. An
// existing entry that is not a Banbot HTTP entry is never touched.
func editRemoteJSON(client, name string, entry map[string]any) func([]byte) ([]byte, error) {
	return func(existing []byte) ([]byte, error) {
		key := mcp.ServersKey(client)
		config, servers := map[string]json.RawMessage{}, map[string]json.RawMessage{}
		var err error
		if existing != nil {
			if config, err = mcpJSONObject(existing); err != nil {
				return nil, err
			}
			if raw, found := config[key]; found {
				if servers, err = mcpJSONObject(raw); err != nil {
					return nil, err
				}
			}
		}
		prior := servers[name]
		if prior != nil && !mcp.IsManagedRemoteEntry(name, prior) {
			return nil, fmt.Errorf("existing server %q was not created by Banbot and is left untouched; pick another --name or remove it yourself", name)
		}
		if entry == nil {
			if prior == nil {
				return existing, nil
			}
			delete(servers, name)
		} else {
			raw, err := json.Marshal(entry)
			if err != nil {
				return nil, err
			}
			if prior != nil && jsonDeepEqual(prior, raw) {
				return existing, nil
			}
			servers[name] = raw
		}
		if config[key], err = json.Marshal(servers); err != nil {
			return nil, err
		}
		raw, err := json.MarshalIndent(config, "", "  ")
		return append(raw, '\n'), err
	}
}

func remoteTOMLMarkers(name string) (start, end string) {
	return "\n# BEGIN BANBOT MCP " + name + "\n", "# END BANBOT MCP " + name + "\n"
}

// editRemoteTOML manages a marked block per server in Codex's config.toml.
// snippet nil removes the block.
func editRemoteTOML(name string, snippet []byte) func([]byte) ([]byte, error) {
	return func(existing []byte) ([]byte, error) {
		parse := func(raw []byte) (map[string]any, error) {
			out := map[string]any{}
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
		_, present := servers[name]
		startMark, endMark := remoteTOMLMarkers(name)
		base := existing
		var block []byte
		if snippet != nil {
			block = bytes.Join([][]byte{[]byte(startMark), snippet, []byte(endMark)}, nil)
		}
		if present {
			start, end := bytes.Index(existing, []byte(startMark)), bytes.Index(existing, []byte(endMark))
			if start < 0 || end < start || bytes.Count(existing, []byte(startMark)) != 1 || bytes.Count(existing, []byte(endMark)) != 1 {
				return nil, fmt.Errorf("existing Codex server %q was not created by Banbot and is left untouched; pick another --name", name)
			}
			end += len(endMark)
			if snippet != nil && bytes.Equal(existing[start:end], block) {
				return existing, nil
			}
			base = bytes.Join([][]byte{existing[:start], existing[end:]}, nil)
		}
		if snippet == nil {
			return base, nil
		}
		next := bytes.Join([][]byte{base, block}, nil)
		parsed, err := parse(next)
		if err != nil {
			return nil, fmt.Errorf("cannot append the managed entry to this Codex config")
		}
		if _, ok := parsed["mcp_servers"].(map[string]any)[name]; !ok {
			return nil, fmt.Errorf("cannot append the managed entry to this Codex config")
		}
		return next, nil
	}
}

/* ------------------------------ remote install ------------------------------- */

type remoteParams struct {
	clients                 []string
	role                    pairing.Audience
	name, url, account      string
	tokenEnv, token         string
	scope, project          string
	apply, uninstall, force bool
}

func normalizeMCPURL(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("--url must be an http(s) URL without credentials, query or fragment")
	}
	path := strings.TrimRight(u.Path, "/")
	if !strings.HasSuffix(path, mcp.HTTPPath) {
		path += mcp.HTTPPath
	}
	u.Path = path
	return u.String(), nil
}

func (p remoteParams) entryName() string {
	if p.role == pairing.AudienceLive && pairing.ManagedName(p.name) {
		return p.name
	}
	return pairing.EntryName(p.role, p.name)
}

// installRemote writes (or previews/removes) one entry per client and returns
// the per-client report lines.
func installRemote(out io.Writer, p remoteParams) error {
	name := p.entryName()
	refused := error(nil)
	handled := 0
	for _, client := range p.clients {
		display := mcp.RemoteEntry{Name: name, URL: p.url, TokenEnv: p.tokenEnv, Token: p.token, Account: p.account}
		if client == pairing.ClientGeneric {
			snippet, err := display.Snippet(client)
			if err != nil {
				return err
			}
			fmt.Fprintf(out, "Add this to your MCP client (set BANBOT_MCP_TOKEN to your token):\n%s", snippet)
			handled++
			continue
		}
		if p.projectLevel(client) && p.tokenEnv == "" && p.token != "" && !p.force {
			if p.scope == "project" {
				return fmt.Errorf("a project-level config may be committed to git; use --token-env, --scope user, or --force to accept a plaintext token")
			}
			// VS Code reaches the project by default; other detected clients are still configured.
			err := fmt.Errorf("VS Code keeps MCP servers in the project's .vscode/mcp.json, which may be committed to git; " +
				"use --token-env VAR to write only an environment-variable reference, or --force to accept a plaintext token")
			if len(p.clients) == 1 {
				return err
			}
			fmt.Fprintf(out, "%s: skipped: %v\n", client, err)
			refused = err
			continue
		}
		if p.token == "" && p.tokenEnv == "" && !p.uninstall {
			return fmt.Errorf("a token is required: use `bot mcp connect <code>`, --token-env or --token-file")
		}
		target, isTOML, err := remoteTargetFor(client, p.scope, p.project)
		if err != nil {
			fmt.Fprintf(out, "%s: skipped: %v\n", client, err)
			if len(p.clients) == 1 {
				return err
			}
			refused = err
			continue
		}
		handled++
		path := filepath.Join(target.root, target.name)
		build := func(token string) (func([]byte) ([]byte, error), []byte, error) {
			if p.uninstall {
				if isTOML {
					return editRemoteTOML(name, nil), nil, nil
				}
				return editRemoteJSON(client, name, nil), nil, nil
			}
			e := mcp.RemoteEntry{Name: name, URL: p.url, TokenEnv: p.tokenEnv, Token: token, Account: p.account}
			if e.TokenEnv == "" && e.Token == "" {
				e.Token = placeholderToken
			}
			if isTOML {
				snippet, err := e.Snippet(client)
				return editRemoteTOML(name, snippet), snippet, err
			}
			entry, err := e.Entry(client)
			return editRemoteJSON(client, name, entry), nil, err
		}
		// Paths are printed, never snippets, so the real token is safe to use here.
		edit, _, err := build(p.token)
		if err != nil {
			return err
		}
		backup, changed, err := target.updateWith(edit, true, !p.uninstall, isTOML && os.Getenv("CODEX_HOME") != "")
		if err != nil {
			return fmt.Errorf("%s: %w", client, err)
		}
		verb := "install"
		if p.uninstall {
			verb = "uninstall"
		}
		switch {
		case !changed:
			fmt.Fprintf(out, "%s: no change needed for %s\n", client, path)
			continue
		case !p.apply:
			fmt.Fprintf(out, "%s: dry run: would %s %s (%s) in %s", client, verb, name, p.url, path)
			if p.token != "" && p.tokenEnv == "" {
				fmt.Fprint(out, " (token stored in the file, permissions 0600)")
				if p.projectLevel(client) {
					fmt.Fprint(out, "; it is inside the project, keep it out of version control")
				}
			}
			fmt.Fprintln(out)
			continue
		}
		backup, _, err = target.updateWith(edit, false, !p.uninstall, isTOML && os.Getenv("CODEX_HOME") != "")
		if err != nil {
			return fmt.Errorf("%s: %w", client, err)
		}
		fmt.Fprintf(out, "%s: %s complete in %s\n", client, verb, path)
		if backup != "" {
			fmt.Fprintf(out, "%s: backup %s\n", client, filepath.Join(target.root, backup))
		}
		if p.token != "" && p.tokenEnv == "" && !p.uninstall {
			fmt.Fprintf(out, "%s: note: the token is stored in plain text in %s (owner-only permissions). Revoke it in the Banbot UI if the file leaks.\n", client, path)
			if p.projectLevel(client) {
				fmt.Fprintf(out, "%s: note: %s is inside the project; keep it out of version control (add it to .gitignore).\n", client, path)
			}
		}
	}
	if handled == 0 {
		return refused
	}
	return nil
}

// projectLevel reports whether the client's entry lands in a file of the project directory.
func (p remoteParams) projectLevel(client string) bool {
	return p.scope == "project" || p.scope == "" && client == pairing.ClientVSCode
}

/* --------------------------------- connect ----------------------------------- */

func isLoopbackURL(u *url.URL) bool {
	host := u.Hostname()
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

// parseConnectArg accepts a bare pairing code (with --from or the default
// research address) or a URL carrying the code in ?code= or #code=.
func parseConnectArg(arg, from string) (base, code string, err error) {
	arg = strings.TrimSpace(arg)
	if strings.Contains(arg, "://") {
		u, err := url.Parse(arg)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return "", "", fmt.Errorf("invalid connect URL")
		}
		code = u.Query().Get("code")
		if code == "" {
			if frag, perr := url.ParseQuery(u.Fragment); perr == nil {
				code = frag.Get("code")
			}
		}
		path := strings.TrimSuffix(strings.TrimRight(u.Path, "/"), "/api/connect/exchange")
		path = strings.TrimSuffix(path, "/connect")
		return u.Scheme + "://" + u.Host + strings.TrimRight(path, "/"), code, nil
	}
	if from == "" {
		from = os.Getenv("BANBOT_CONNECT_URL")
	}
	if from == "" {
		from = defaultResearchBase
	}
	base, err = pairing.ValidBaseURL(from)
	return base, arg, err
}

func redeemCode(ctx context.Context, base string, req pairing.ExchangeRequest, allowHTTP bool) (pairing.ExchangeResponse, error) {
	var resp pairing.ExchangeResponse
	u, err := url.Parse(base)
	if err != nil {
		return resp, err
	}
	if u.Scheme == "http" && !isLoopbackURL(u) && !allowHTTP {
		return resp, fmt.Errorf("refusing to send the pairing code over plain http to %s; use https or pass --allow-insecure-http", u.Host)
	}
	body, _ := json.Marshal(req)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/connect/exchange", bytes.NewReader(body))
	if err != nil {
		return resp, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(httpReq)
	if err != nil {
		return resp, fmt.Errorf("cannot reach %s: is the Banbot server running and --mcp enabled?", u.Host)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	switch {
	case res.StatusCode == http.StatusTooManyRequests:
		return resp, fmt.Errorf("too many attempts; wait %ss and ask for a new pairing code", res.Header.Get("Retry-After"))
	case res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusNotFound:
		if !fromExchange(res, raw) {
			return resp, notExchange(ctx, client, base, res)
		}
		return resp, fmt.Errorf("the pairing code is invalid, expired or already used; ask the user to generate a new one")
	case res.StatusCode != http.StatusOK:
		return resp, fmt.Errorf("pairing failed with HTTP %d", res.StatusCode)
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return resp, fmt.Errorf("unexpected response from the server")
	}
	// The server must not redirect the credential to a different host.
	su, err := url.Parse(resp.URL)
	if err != nil || !strings.EqualFold(su.Hostname(), u.Hostname()) {
		return resp, fmt.Errorf("the server returned an MCP address on a different host; refusing")
	}
	return resp, nil
}

// fromExchange reports whether a refusal came from the pairing endpoint, which answers 401 with a JSON
// error. Anything else is some other server, or a route that is not there.
func fromExchange(res *http.Response, raw []byte) bool {
	var body struct {
		Error any `json:"error"`
	}
	return res.StatusCode == http.StatusUnauthorized && json.Unmarshal(raw, &body) == nil && body.Error != nil
}

// notExchange says what answers at base instead of the pairing endpoint, using the unauthenticated
// ping that the Web UI and a bot's dashboard both serve. The code has not been spent.
func notExchange(ctx context.Context, client *http.Client, base string, res *http.Response) error {
	var ping struct {
		Status string `json:"status"`
		MCP    string `json:"mcp"`
	}
	webUI := strings.Contains(res.Header.Get("WWW-Authenticate"), `realm="BanBot WebUI"`)
	if req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/ping", nil); err == nil && !webUI {
		if got, err := client.Do(req); err == nil {
			defer got.Body.Close()
			if got.StatusCode == http.StatusOK {
				_ = json.NewDecoder(io.LimitReader(got.Body, 4<<10)).Decode(&ping)
			}
			webUI = ping.Status == "dev"
		}
	}
	switch {
	case webUI:
		port := "http://127.0.0.1:8001 (the default MCP port of `bot web`; --mcp-port changes it)"
		if u, err := url.Parse(ping.MCP); err == nil && u.Host != "" {
			port = u.Scheme + "://" + u.Host
		}
		return fmt.Errorf("%s is the Banbot Web UI, not its MCP endpoint, so it cannot exchange pairing codes; "+
			"the code is still unused. Re-run with --from %s", base, port)
	case ping.Status == "pong":
		return fmt.Errorf("%s is a Banbot bot's dashboard without a pairing endpoint: MCP is off there "+
			"(set api_server.mcp.enable: true and restart the bot); the code is still unused", base)
	}
	return fmt.Errorf("%s has no pairing endpoint (HTTP %d): it is not a Banbot MCP address, probably a wrong port. "+
		"Use --from with the MCP port of `bot web` (default http://127.0.0.1:8001) or the dashboard address of a live bot",
		base, res.StatusCode)
}

func newMCPConnectCommand() *cobra.Command {
	var client, from, scope, tokenEnv, projectDir, lang string
	var apply, yes, force, insecure, noDoctor, skills bool
	cmd := &cobra.Command{
		Use:   "connect <code|URL>",
		Short: "pair this machine's Agent client with a Banbot server using a one-time code",
		Long: "Exchange a one-time pairing code (created by a person in the Banbot UI) for an access token,\n" +
			"write the MCP entry into the Agent client's configuration, and verify it.\n" +
			"Without --apply (or --yes) it only previews and does NOT consume the code.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			apply = apply || yes
			lang, err := skillLang(lang)
			if err != nil {
				return err
			}
			base, code, err := parseConnectArg(args[0], from)
			if err != nil {
				return err
			}
			if code == "" {
				return fmt.Errorf("no pairing code found in the argument")
			}
			if projectDir == "" {
				projectDir = "."
			}
			project, err := mcpAbsolutePath(projectDir, "--project-dir")
			if err != nil {
				return err
			}
			normalized, ok := pairing.NormalizeClient(client)
			if client == "" {
				normalized, ok = "auto", true
			}
			if client == "auto" {
				normalized, ok = "auto", true
			}
			if !ok {
				return fmt.Errorf("--client must be one of %s, or auto", strings.Join(pairing.Clients, ", "))
			}
			if normalized == pairing.ClientGeneric && apply && tokenEnv == "" {
				return fmt.Errorf("--client generic writes no client configuration, so --apply would spend the one-time code for nothing: "+
					"name your client with --client (%s), or add --token-env BANBOT_MCP_TOKEN to save the token and print a snippet that reads it; "+
					"the code is still unused", strings.Join(remoteClients, ", "))
			}
			clients := []string{normalized}
			if normalized == "auto" {
				if clients = detectClients(project); len(clients) == 0 {
					return fmt.Errorf("no supported Agent client detected; pass --client generic to get a snippet")
				}
			}
			out := cmd.ErrOrStderr()
			preview, err := redeemCode(cmd.Context(), base, pairing.ExchangeRequest{Code: code, Preview: true}, insecure)
			if err != nil {
				return err
			}
			if preview.Role == pairing.AudienceResearch && scope == "" && slices.Contains(clients, pairing.ClientVSCode) {
				scope = ""
			}
			params := remoteParams{clients: clients, role: preview.Role, name: preview.ServerName, url: preview.URL,
				account: preview.Account, tokenEnv: tokenEnv, scope: scope, project: project, force: force}
			params.name = preview.ServerName
			if !pairing.ManagedName(params.name) {
				return fmt.Errorf("the server returned an unexpected entry name; refusing")
			}
			fmt.Fprintf(out, "Server: %s (%s) at %s\nAccess level: %s, valid until %s\n", preview.ServerName, preview.Role, preview.URL,
				preview.Level, preview.ExpiresAt.Local().Format("2006-01-02 15:04"))
			if !apply {
				// Dry run with a placeholder token; the pairing code stays unused.
				params.token = placeholderToken
				if tokenEnv != "" {
					params.token = ""
				}
				if err := installRemote(out, params); err != nil {
					return err
				}
				fmt.Fprintln(out, "Preview only. Re-run with --apply after the user agrees.")
				return nil
			}
			// Validate every target before spending the one-time code.
			params.token = placeholderToken
			if tokenEnv != "" {
				params.token = ""
			}
			if err := installRemote(io.Discard, params); err != nil {
				return err
			}
			got, err := redeemCode(cmd.Context(), base, pairing.ExchangeRequest{Code: code}, insecure)
			if err != nil {
				return err
			}
			home, err := mcpHome()
			if err != nil {
				return err
			}
			tokenFile := filepath.Join(home, got.ServerName+".token")
			if err := writePrivateFile(tokenFile, []byte(got.Auth.Token+"\n")); err != nil {
				return fmt.Errorf("save token: %w", err)
			}
			params.token = got.Auth.Token
			params.apply = true
			if tokenEnv != "" {
				params.token = ""
				fmt.Fprintf(out, "Set %s before starting your client, for example: export %s=\"$(cat %s)\"\n", tokenEnv, tokenEnv, tokenFile)
			}
			if err := installRemote(out, params); err != nil {
				return err
			}
			clientName := clients[0]
			if len(clients) > 1 {
				clientName = "auto"
			}
			if err := saveConnection(connectionRecord{Name: got.ServerName, URL: got.URL, Role: string(got.Role), Level: got.Level,
				Account: got.Account, Client: clientName, TokenEnv: tokenEnv, TokenFile: tokenFile, ExpiresAt: got.ExpiresAt}); err != nil {
				return err
			}
			fmt.Fprintf(out, "Token saved to %s (owner-only). It expires %s.\n", tokenFile, got.ExpiresAt.Local().Format("2006-01-02 15:04"))
			if skills {
				for _, c := range clients {
					if err := installSkills(out, c, "", scope, project, lang, false); err != nil {
						fmt.Fprintf(out, "skills: %v\n", err)
					}
				}
			}
			if noDoctor {
				return nil
			}
			return runHTTPDoctor(cmd.Context(), cmd.OutOrStdout(), httpDoctorArgs{url: got.URL, token: got.Auth.Token, account: got.Account,
				expires: got.ExpiresAt, timeout: 20 * time.Second})
		},
	}
	f := cmd.Flags()
	f.StringVar(&client, "client", "auto", "claude-code, codex, cursor, claude-desktop, vscode, gemini-cli, windsurf, generic or auto")
	f.StringVar(&from, "from", "", "server base URL that issued the code (default http://127.0.0.1:8001 or $BANBOT_CONNECT_URL)")
	f.StringVar(&scope, "scope", "", "user or project (default: user; vscode: project)")
	f.StringVar(&tokenEnv, "token-env", "", "reference this environment variable in the client config instead of writing the token")
	f.StringVar(&projectDir, "project-dir", "", "project directory for project-scope configs")
	f.BoolVar(&apply, "apply", false, "redeem the code and write the configuration")
	f.BoolVar(&yes, "yes", false, "same as --apply")
	f.BoolVar(&force, "force", false, "allow a plaintext token in a project-level config")
	f.BoolVar(&insecure, "allow-insecure-http", false, "allow sending the code over plain http to a non-local host")
	f.BoolVar(&noDoctor, "no-doctor", false, "skip the connection check after applying")
	f.BoolVar(&skills, "skills", false, "also install the Banbot skills for the client")
	f.StringVar(&lang, "lang", "", skillLangUsage)
	return cmd
}

/* ---------------------------------- doctor ----------------------------------- */

type httpDoctorArgs struct {
	url, token, account string
	expires             time.Time
	timeout             time.Duration
}

type bearerTransport struct {
	token, account string
	next           http.RoundTripper
}

func (t bearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+t.token)
	if t.account != "" {
		r.Header.Set("X-Account", t.account)
	}
	return t.next.RoundTrip(r)
}

// runHTTPDoctor checks the Streamable HTTP endpoint: handshake, server name,
// tool set and access level, and token lifetime. Output never includes the token.
func runHTTPDoctor(ctx context.Context, out io.Writer, a httpDoctorArgs) error {
	ctx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	if !a.expires.IsZero() {
		if left := time.Until(a.expires); left <= 0 {
			return fmt.Errorf("the token expired at %s; ask the user to generate a new pairing code", a.expires.Local().Format("2006-01-02 15:04"))
		}
	}
	httpClient := &http.Client{Transport: bearerTransport{token: a.token, account: a.account, next: http.DefaultTransport},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	client := protocolClient()
	session, err := client.Connect(ctx, protocolHTTPTransport(a.url, httpClient), nil)
	if err != nil {
		if strings.Contains(err.Error(), "401") || strings.Contains(strings.ToLower(err.Error()), "unauthorized") {
			return fmt.Errorf("the server rejected the token (expired, revoked or wrong account); ask the user for a new pairing code")
		}
		return fmt.Errorf("MCP handshake failed at %s; check that the server is running with MCP enabled", a.url)
	}
	defer session.Close()
	identity := session.InitializeResult()
	if identity == nil || identity.ServerInfo == nil || !strings.HasPrefix(identity.ServerInfo.Name, "banbot") {
		return fmt.Errorf("the endpoint did not identify itself as a Banbot server")
	}
	total, writes := 0, 0
	declared := dev.NewEmptyServer().MCPRegistry()
	for tool, err := range session.Tools(ctx, nil) {
		if err != nil {
			return fmt.Errorf("MCP tools/list failed")
		}
		total++
		if !mcpToolReadOnly(declared, tool) {
			writes++
		}
	}
	if total == 0 {
		return fmt.Errorf("the server exposes no tools; check the access level and account")
	}
	access := "read-only"
	if writes > 0 {
		access = fmt.Sprintf("includes %d tools that can change things (operate/trade level)", writes)
	}
	fmt.Fprintf(out, "MCP handshake OK (%s), server %s\nTools: %d, %s\n", identity.ProtocolVersion, identity.ServerInfo.Name, total, access)
	if !a.expires.IsZero() {
		fmt.Fprintf(out, "Token valid until %s (%s left)\n", a.expires.Local().Format("2006-01-02 15:04"), time.Until(a.expires).Round(time.Minute))
	}
	return nil
}

var errNoToken = errors.New("a token is required: use --token-env, --token-file or --name of a saved connection")

func readTokenFile(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("cannot read token file")
	}
	return strings.TrimSpace(string(raw)), nil
}

// resolveDoctorToken finds the token without ever printing it.
func resolveDoctorToken(env, file string, rec *connectionRecord) (string, error) {
	switch {
	case env != "":
		if v := os.Getenv(env); v != "" {
			return strings.TrimPrefix(v, "Bearer "), nil
		}
		return "", fmt.Errorf("environment variable %s is empty or not set in this shell", env)
	case file != "":
		return readTokenFile(file)
	case rec != nil && rec.TokenFile != "":
		if tok, err := readTokenFile(rec.TokenFile); err == nil {
			return tok, nil
		}
		if rec.TokenEnv != "" {
			return resolveDoctorToken(rec.TokenEnv, "", nil)
		}
		return "", fmt.Errorf("saved token file is unreadable; reconnect with a new pairing code")
	case rec != nil && rec.TokenEnv != "":
		return resolveDoctorToken(rec.TokenEnv, "", nil)
	}
	return "", errNoToken
}

/* ------------------------------- token (local) ------------------------------- */

func newMCPTokenCommand() *cobra.Command {
	var datadir string
	storePath := func() (string, error) {
		if datadir == "" {
			datadir = os.Getenv("BanDataDir")
		}
		if datadir == "" {
			return "", fmt.Errorf("--datadir or BanDataDir is required")
		}
		abs, err := mcpAbsolutePath(datadir, "--datadir")
		return filepath.Join(abs, "mcp", "tokens.json"), err
	}
	root := &cobra.Command{Use: "token", Short: "manage local research API tokens (a person at the keyboard only)"}
	root.PersistentFlags().StringVar(&datadir, "datadir", "", "research data directory (defaults to BanDataDir)")
	var level, label string
	var ttl time.Duration
	create := &cobra.Command{Use: "create", Short: "create a research API token and print it once", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			lv, err := pairing.ParseLevel(level)
			if err != nil {
				return err
			}
			// An Agent runs commands without a terminal; raising the level needs a person.
			if lv > pairing.LevelRead && !stdinIsTerminal() {
				return fmt.Errorf("creating an %s token needs an interactive terminal; ask the user to run this command, or create a pairing code in the Web UI", lv)
			}
			path, err := storePath()
			if err != nil {
				return err
			}
			store, err := pairing.OpenStore(path, pairing.Policy{})
			if err != nil {
				return err
			}
			secret, tok, err := store.CreateToken(pairing.Creator{Name: "cli", Human: true, MaxLevel: pairing.LevelOperate},
				pairing.Spec{Label: label, Level: lv, Audience: pairing.AudienceResearch, TTL: ttl})
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.ErrOrStderr(), "Token %s (%s) expires %s. It is shown only once:\n", tok.ID, tok.Level, tok.Expires.Local().Format("2006-01-02 15:04"))
			_, err = fmt.Fprintln(cmd.OutOrStdout(), secret)
			return err
		}}
	create.Flags().StringVar(&level, "level", "read", "read or operate")
	create.Flags().StringVar(&label, "label", "cli", "label shown in the token list")
	create.Flags().DurationVar(&ttl, "ttl", 0, "lifetime, e.g. 24h (default: 7d for read, 24h for operate)")
	list := &cobra.Command{Use: "list", Short: "list tokens (redacted)", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			path, err := storePath()
			if err != nil {
				return err
			}
			store, err := pairing.OpenStore(path, pairing.Policy{})
			if err != nil {
				return err
			}
			views, err := store.List()
			if err != nil {
				return err
			}
			for _, v := range views {
				state := "active"
				switch {
				case v.Revoked:
					state = "revoked"
				case v.Expired:
					state = "expired"
				}
				fmt.Fprintf(cmd.OutOrStdout(), "%s\t%s\t%s\t%s\t%s\texpires %s\n", v.ID, v.Audience, v.Level, state, v.Label, v.Expires.Local().Format("2006-01-02 15:04"))
			}
			return nil
		}}
	revoke := &cobra.Command{Use: "revoke <id>", Short: "revoke a token", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path, err := storePath()
			if err != nil {
				return err
			}
			store, err := pairing.OpenStore(path, pairing.Policy{})
			if err != nil {
				return err
			}
			if err := store.Revoke(pairing.Creator{Name: "cli", Human: true}, args[0]); err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.ErrOrStderr(), "revoked", args[0])
			return err
		}}
	root.AddCommand(create, list, revoke)
	return root
}

func stdinIsTerminal() bool {
	return term.IsTerminal(int(os.Stdin.Fd()))
}

/* ------------------------- command glue (install/config/doctor) ------------------------- */

type remoteInstallFlags struct {
	client, role, name, url, tokenEnv, tokenFile, scope, account, project string
	apply, uninstall, force                                               bool
}

func parseRole(role string) (pairing.Audience, error) {
	switch strings.ToLower(role) {
	case "", "research":
		return pairing.AudienceResearch, nil
	case "live":
		return pairing.AudienceLive, nil
	case "fleet":
		return pairing.AudienceFleet, nil
	}
	return "", fmt.Errorf("--role must be research, live or fleet")
}

func runRemoteInstallCommand(cmd *cobra.Command, f remoteInstallFlags) error {
	role, err := parseRole(f.role)
	if err != nil {
		return err
	}
	if f.url == "" && role == pairing.AudienceResearch {
		f.url = defaultResearchBase
	}
	if f.url == "" {
		return fmt.Errorf("--url is required for the %s role", role)
	}
	mcpURL, err := normalizeMCPURL(f.url)
	if err != nil {
		return err
	}
	if f.project == "" {
		f.project = "."
	}
	project, err := mcpAbsolutePath(f.project, "--project-dir")
	if err != nil {
		return err
	}
	p := remoteParams{role: role, name: f.name, url: mcpURL, account: f.account, tokenEnv: f.tokenEnv,
		scope: f.scope, project: project, apply: f.apply, uninstall: f.uninstall, force: f.force}
	if f.tokenFile != "" && f.tokenEnv == "" {
		if p.token, err = readTokenFile(f.tokenFile); err != nil || p.token == "" {
			return fmt.Errorf("--token-file is empty or unreadable")
		}
	}
	switch client := f.client; client {
	case "", "auto":
		if p.clients = detectClients(project); len(p.clients) == 0 {
			return fmt.Errorf("no supported Agent client detected; pass --client")
		}
	default:
		c, ok := pairing.NormalizeClient(client)
		if !ok {
			return fmt.Errorf("--client must be one of %s, or auto", strings.Join(pairing.Clients, ", "))
		}
		p.clients = []string{c}
	}
	if err := installRemote(cmd.ErrOrStderr(), p); err != nil {
		return err
	}
	if !f.apply {
		fmt.Fprintln(cmd.ErrOrStderr(), "Preview only. Add --apply (or --yes) to write.")
	}
	return nil
}

// runAutoStdioInstall installs the legacy stdio entry into every detected
// stdio-capable client by re-running the install command for each.
func runAutoStdioInstall(cmd *cobra.Command, opts mcpLaunchOptions, apply, uninstall bool) error {
	project, err := opts.projectDir()
	if err != nil {
		return err
	}
	var found []string
	for _, c := range detectClients(project) {
		if validateMCPClient(c) == nil {
			found = append(found, c)
		}
	}
	if len(found) == 0 {
		return fmt.Errorf("no supported Agent client detected; pass --client")
	}
	for _, c := range found {
		sub := newMCPInstallCommand()
		sub.SetOut(cmd.OutOrStdout())
		sub.SetErr(cmd.ErrOrStderr())
		args := []string{"--client", c, "--project-dir", opts.project, "--datadir", opts.data, "--binary", opts.binary}
		for _, cfg := range opts.configs {
			args = append(args, "--config", cfg)
		}
		if opts.research {
			args = append(args, "--allow-research-run")
		}
		if apply {
			args = append(args, "--apply")
		}
		if uninstall {
			args = append(args, "--uninstall")
		}
		sub.SetArgs(args)
		sub.SilenceUsage = true
		if err := sub.ExecuteContext(cmd.Context()); err != nil {
			return fmt.Errorf("%s: %w", c, err)
		}
	}
	return nil
}

func printRemoteSnippet(cmd *cobra.Command, client, mcpURL, role, name, account, tokenEnv string) error {
	c, ok := pairing.NormalizeClient(client)
	if !ok {
		return fmt.Errorf("--client must be one of %s", strings.Join(pairing.Clients, ", "))
	}
	r, err := parseRole(role)
	if err != nil {
		return err
	}
	u, err := normalizeMCPURL(mcpURL)
	if err != nil {
		return err
	}
	snippet, err := mcp.RemoteEntry{Name: pairing.EntryName(r, name), URL: u, TokenEnv: tokenEnv, Account: account}.Snippet(c)
	if err != nil {
		return err
	}
	_, err = cmd.OutOrStdout().Write(snippet)
	return err
}

func runHTTPDoctorCommand(cmd *cobra.Command, mcpURL, name, tokenEnv, tokenFile, account, client string, timeout time.Duration) error {
	var rec *connectionRecord
	if name != "" {
		saved, err := loadConnection(name)
		if err != nil {
			return err
		}
		rec = &saved
		if mcpURL == "" {
			mcpURL = saved.URL
		}
		if account == "" {
			account = saved.Account
		}
	}
	u, err := normalizeMCPURL(mcpURL)
	if err != nil {
		return err
	}
	token, err := resolveDoctorToken(tokenEnv, tokenFile, rec)
	if err != nil {
		return err
	}
	args := httpDoctorArgs{url: u, token: token, account: account, timeout: timeout}
	if rec != nil {
		args.expires = rec.ExpiresAt
	}
	if err := runHTTPDoctor(cmd.Context(), cmd.OutOrStdout(), args); err != nil {
		return err
	}
	if client != "" && name != "" {
		return checkClientHasEntry(cmd.OutOrStdout(), client, name)
	}
	return nil
}

// checkClientHasEntry verifies that the AI client's own configuration file
// contains the saved connection, so "doctor passes" also means "the client
// will actually see it after a restart". generic/auto have no fixed file.
func checkClientHasEntry(out io.Writer, client, name string) error {
	if client == "" || client == "auto" || client == "generic" {
		return nil
	}
	target, _, err := remoteTargetFor(client, "", ".")
	if err != nil {
		return err
	}
	path := filepath.Join(target.root, target.name)
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("the %s configuration %s cannot be read; re-run `bot mcp connect <code> --client %s --apply`", client, path, client)
	}
	if !strings.Contains(string(raw), name) {
		return fmt.Errorf("the %s configuration %s has no %q entry; re-run `bot mcp connect <code> --client %s --apply`", client, path, name, client)
	}
	_, err = fmt.Fprintf(out, "Client configuration OK: %s lists %s (restart %s to load it)\n", path, name, client)
	return err
}
