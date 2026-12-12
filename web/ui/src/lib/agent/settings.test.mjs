import assert from 'node:assert/strict';
import test from 'node:test';
import { mcpEndpoint, mcpSnippet } from './settings.ts';

test('MCP endpoints use the dev loopback listener or the selected bot base URL', () => {
	assert.equal(mcpEndpoint('http://127.0.0.1:8781/api/mcp'), 'http://127.0.0.1:8781/api/mcp');
	assert.equal(
		mcpEndpoint('/api/mcp', 'https://bot.example/node/'),
		'https://bot.example/node/api/mcp'
	);
	assert.equal(mcpEndpoint('/api/mcp', 'http://[::1]:8001'), 'http://[::1]:8001/api/mcp');
	assert.equal(mcpEndpoint('https://evil.example/api/mcp'), undefined);
});

test('MCP endpoints reject path overrides, credential-bearing URLs and config injection', () => {
	for (const path of [
		'//evil.example/api/mcp',
		'/../api/login',
		'/api/mcp?command=anything',
		'/api/%2e%2e/api/mcp'
	]) {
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

test('the settings page copies local snippets as supplied by the server', () => {
	const settings = {
		mcp_snippets: { stdio: { codex: 'stdio snippet' }, http: { cursor: 'HTTP snippet' } }
	};
	assert.equal(mcpSnippet(settings, 'codex', 'stdio'), 'stdio snippet');
	assert.equal(mcpSnippet(settings, 'cursor', 'http'), 'HTTP snippet');
	assert.equal(mcpSnippet(settings, 'cursor', 'stdio'), '');
});

test('live snippets bind the selected bot URL and preserve all other text', () => {
	const cursor = '{"url":"/api/mcp","headers":{"X-Account":"${env:BANBOT_MCP_ACCOUNT}"}}';
	const codex = "[mcp_servers.banbot-live]\nurl = '/api/mcp'\n";
	const settings = { mcp: { url: '/api/mcp' }, mcp_snippets: { http: { cursor, codex } } };
	const botURL = "https://bot.example/node/$&'/";
	const expected = "https://bot.example/node/$&'/api/mcp";
	assert.deepEqual(JSON.parse(mcpSnippet(settings, 'cursor', 'http', botURL)), {
		url: expected,
		headers: { 'X-Account': '${env:BANBOT_MCP_ACCOUNT}' }
	});
	assert.equal(
		mcpSnippet(settings, 'codex', 'http', botURL),
		`[mcp_servers.banbot-live]\nurl = "${expected}"\n`
	);
	assert.equal(mcpSnippet(settings, 'cursor', 'http', 'https://user:secret@bot.example'), '');
});
