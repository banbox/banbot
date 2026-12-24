export type MCPAuth = 'none' | 'basic' | 'account_jwt';
export type MCPClient =
	| 'claude-code'
	| 'claude-desktop'
	| 'codex'
	| 'cursor'
	| 'vscode'
	| 'gemini-cli'
	| 'windsurf'
	| 'generic';
type MCPSnippets = Partial<Record<MCPClient, string>>;

export type AgentSettings = {
	model_configured: boolean;
	share_trading_data: boolean;
	share_strategy_source?: boolean;
	default_model?: string;
	models?: { name: string; model?: string; available: boolean; reason?: string }[];
	account: string;
	level: string;
	tools: { name: string; level: string }[];
	mcp: { enabled: boolean; url: string; auth: MCPAuth };
	mcp_snippets?: { stdio?: MCPSnippets; http?: MCPSnippets };
};

export const mcpClients = [
	{ id: 'claude-code', name: 'Claude Code', file: '.mcp.json' },
	{ id: 'claude-desktop', name: 'Claude Desktop', file: 'claude_desktop_config.json' },
	{ id: 'codex', name: 'Codex', file: '~/.codex/config.toml' },
	{ id: 'cursor', name: 'Cursor', file: '.cursor/mcp.json' },
	{ id: 'vscode', name: 'VS Code', file: '.vscode/mcp.json' },
	{ id: 'gemini-cli', name: 'Gemini CLI', file: '~/.gemini/settings.json' },
	{ id: 'windsurf', name: 'Windsurf', file: '~/.codeium/windsurf/mcp_config.json' },
	{ id: 'generic', name: 'Generic', file: '' }
] as const;

export function mcpEndpoint(path: string, botURL?: string): string | undefined {
	try {
		// Reject credentials and client-side interpolation in copied configuration.
		const raw = botURL ?? path;
		if (/\$\{|[\s\\]/.test(raw)) return;
		const url = new URL(raw);
		if (
			!['http:', 'https:'].includes(url.protocol) ||
			url.username ||
			url.password ||
			url.search ||
			url.hash
		)
			return;
		if (botURL !== undefined) {
			if (path !== '/api/mcp') return;
			url.pathname = url.pathname.replace(/\/+$/, '') + path;
		} else if (
			url.protocol !== 'http:' ||
			url.hostname !== '127.0.0.1' ||
			url.pathname !== '/api/mcp'
		) {
			return;
		}
		return url.href;
	} catch {
		return;
	}
}

export function mcpSnippet(
	settings: AgentSettings,
	client: MCPClient,
	transport: 'http' | 'stdio',
	botURL?: string
): string {
	const snippet = settings.mcp_snippets?.[transport]?.[client] ?? '';
	if (transport !== 'http' || botURL === undefined) return snippet;
	const endpoint = mcpEndpoint(settings.mcp.url, botURL);
	if (!endpoint) return '';
	// Bind the quoted relative path in the server-rendered JSON or TOML.
	const path = settings.mcp.url;
	const placeholder = [JSON.stringify(path), `'${path}'`].find((quoted) =>
		snippet.includes(quoted)
	);
	return placeholder ? snippet.replace(placeholder, () => JSON.stringify(endpoint)) : '';
}
