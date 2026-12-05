import assert from 'node:assert/strict';
import test from 'node:test';
import { mcpEndpoint, mcpSnippet } from './settings.ts';

test('MCP endpoints use the dev loopback listener or the selected bot base URL', () => {
	assert.equal(mcpEndpoint('http://127.0.0.1:8781/api/mcp'), 'http://127.0.0.1:8781/api/mcp');
	assert.equal(mcpEndpoint('/api/mcp', 'https://bot.example/node/'), 'https://bot.example/node/api/mcp');
	assert.equal(mcpEndpoint('/api/mcp', 'http://[::1]:8001'), 'http://[::1]:8001/api/mcp');
	assert.equal(mcpEndpoint('https://evil.example/api/mcp'), undefined);
});

test('MCP endpoints reject path overrides, credential-bearing URLs and config injection', () => {
	for (const path of ['//evil.example/api/mcp', '/../api/login', '/api/mcp?command=anything', '/api/%2e%2e/api/mcp']) {
		assert.equal(mcpEndpoint(path, 'https://bot.example'), undefined);
	}
	for (const url of [
		'https://user:secret@bot.example',
		'https://bot.example/?token=secret',
		'https://bot.example/#secret',
		'https://bot.example/\n[mcp_servers.injected]',
		'https://bot.example/${env:SECRET}',
		'https://bot.example\\@evil.example'
	]) {
		assert.equal(mcpEndpoint('/api/mcp', url), undefined);
	}
});

test('stdio snippets keep a fixed executable placeholder and discrete arguments', () => {
	const stdio = { command: '/path/to/banbot', args: ['mcp', '--datadir', '/path/to/data'] };
	for (const client of ['claude', 'cursor']) {
		assert.deepEqual(JSON.parse(mcpSnippet(client)), { mcpServers: { 'banbot-research': stdio } });
	}
	assert.equal(mcpSnippet('codex'), '[mcp_servers.banbot-research]\ncommand = "/path/to/banbot"\nargs = ["mcp","--datadir","/path/to/data"]');
});

test('HTTP snippets supply only client-specific environment references for auth', () => {
	const live = { url: 'https://bot.example/api/mcp', auth: 'account_jwt' };
	const dev = { url: 'http://127.0.0.1:8001/api/mcp', auth: 'basic' };
	const claude = JSON.parse(mcpSnippet('claude', live)).mcpServers['banbot-live'];
	assert.deepEqual(claude, {
		type: 'http',
		url: live.url,
		headers: { 'X-Authorization': '${BANBOT_MCP_AUTHORIZATION}', 'X-Account': '${BANBOT_MCP_ACCOUNT}' }
	});
	const cursor = JSON.parse(mcpSnippet('cursor', live)).mcpServers['banbot-live'];
	assert.deepEqual(cursor, {
		url: live.url,
		headers: { 'X-Authorization': '${env:BANBOT_MCP_AUTHORIZATION}', 'X-Account': '${env:BANBOT_MCP_ACCOUNT}' }
	});
	assert.equal(mcpSnippet('codex', live), '[mcp_servers.banbot-live]\nurl = "https://bot.example/api/mcp"\nenv_http_headers = { "X-Authorization" = "BANBOT_MCP_AUTHORIZATION", "X-Account" = "BANBOT_MCP_ACCOUNT" }');
	assert.deepEqual(JSON.parse(mcpSnippet('cursor', dev)).mcpServers['banbot-research'].headers, {
		Authorization: '${env:BANBOT_MCP_AUTHORIZATION}'
	});
	assert.doesNotMatch(mcpSnippet('codex', { ...dev, auth: 'none' }), /headers/);
});
