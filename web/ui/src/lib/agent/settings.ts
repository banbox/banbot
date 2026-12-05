export type MCPAuth = 'none' | 'basic' | 'account_jwt';
export type MCPClient = 'claude' | 'codex' | 'cursor';

export type AgentSettings = {
	model_configured: boolean;
	share_trading_data: boolean;
	account: string;
	level: string;
	tools: { name: string; level: string }[];
	mcp: { enabled: boolean; url: string; auth: MCPAuth };
};

export const mcpClients = [
	{ id: 'claude', name: 'Claude Code', file: '.mcp.json' },
	{ id: 'codex', name: 'Codex', file: '~/.codex/config.toml' },
	{ id: 'cursor', name: 'Cursor', file: '.cursor/mcp.json' }
] as const;

export function mcpEndpoint(path: string, botURL?: string): string | undefined {
	try {
		// Reject credentials and client-side interpolation in copied configuration.
		const raw = botURL ?? path;
		if (/\$\{|[\s\\]/.test(raw)) return;
		const url = new URL(raw);
		if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash) return;
		if (botURL !== undefined) {
			if (path !== '/api/mcp') return;
			url.pathname = url.pathname.replace(/\/+$/, '') + path;
		} else if (url.protocol !== 'http:' || url.hostname !== '127.0.0.1' || url.pathname !== '/api/mcp') {
			return;
		}
		return url.href;
	} catch {
		return;
	}
}

export function mcpSnippet(client: MCPClient, http?: { url: string; auth: MCPAuth }): string {
	const live = http?.auth === 'account_jwt';
	const server = live ? 'banbot-live' : 'banbot-research';
	const headers = live
		? { 'X-Authorization': 'BANBOT_MCP_AUTHORIZATION', 'X-Account': 'BANBOT_MCP_ACCOUNT' }
		: http?.auth === 'basic' ? { Authorization: 'BANBOT_MCP_AUTHORIZATION' } : {};
	const headerEntries = Object.entries(headers);
	const stdio = { command: '/path/to/banbot', args: ['mcp', '--datadir', '/path/to/data'] };
	if (client === 'codex') {
		const lines = [`[mcp_servers.${server}]`];
		if (http) {
			lines.push(`url = ${JSON.stringify(http.url)}`);
			if (headerEntries.length) {
				const env = headerEntries.map(([name, key]) => `${JSON.stringify(name)} = ${JSON.stringify(key)}`);
				lines.push(`env_http_headers = { ${env.join(', ')} }`);
			}
		} else {
			lines.push(`command = ${JSON.stringify(stdio.command)}`, `args = ${JSON.stringify(stdio.args)}`);
		}
		return lines.join('\n');
	}
	const entry = http ? {
		...(client === 'claude' ? { type: 'http' } : {}),
		url: http.url,
		...(headerEntries.length ? { headers: Object.fromEntries(headerEntries.map(([name, key]) => [
			name, '${' + (client === 'cursor' ? 'env:' : '') + key + '}'
		])) } : {})
	} : stdio;
	return JSON.stringify({ mcpServers: { [server]: entry } }, null, 2);
}
