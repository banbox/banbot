import assert from 'node:assert/strict';
import test from 'node:test';
import {
	CLIENT_IDS,
	HINT_KEY,
	codeBody,
	connectErrorKind,
	connectPaths,
	dismissHint,
	formatCountdown,
	hasActiveConnection,
	hintDismissed,
	killSwitchOn,
	levelsFor,
	parseCode,
	parseTokens,
	realAccountOf,
	remainingSeconds,
	statusOf,
	tokenStatus,
	liveMcpOff
} from './connect.ts';

test('paths differ per side: research under /dev, live relative to /api/bot', () => {
	assert.deepEqual(connectPaths(false), {
		code: '/dev/connect/code',
		tokens: '/dev/connect/tokens',
		revoke: '/dev/connect/revoke'
	});
	assert.deepEqual(connectPaths(true), {
		code: '/connect/code',
		tokens: '/connect/tokens',
		revoke: '/connect/revoke'
	});
});

test('request body carries password and base_url on live only', () => {
	const form = {
		level: 'read',
		client: 'codex',
		lang: 'zh-CN',
		label: ' ',
		baseUrl: ' https://b.example ',
		password: 'pw'
	};
	assert.deepEqual(codeBody(false, form), { level: 'read', client: 'codex', lang: 'zh' });
	assert.deepEqual(codeBody(true, form), {
		level: 'read',
		client: 'codex',
		lang: 'zh',
		base_url: 'https://b.example',
		password: 'pw'
	});
	assert.equal(codeBody(false, { ...form, lang: 'en-US', label: ' mine ' }).lang, 'en');
	assert.equal(codeBody(false, { ...form, label: ' mine ' }).label, 'mine');
	assert.equal(codeBody(true, { level: 'trade', client: 'generic', lang: 'en' }).password, '');
});

test('trade level is offered on the live side only; all eight clients exist', () => {
	assert.deepEqual(levelsFor(false), ['read', 'operate']);
	assert.deepEqual(levelsFor(true), ['read', 'operate', 'trade']);
	assert.equal(CLIENT_IDS.length, 8);
	assert.equal(CLIENT_IDS.at(-1), 'generic');
});

test('code response needs a prompt and a valid expiry', () => {
	const ok = parseCode({
		code: 'c',
		expires_at: '2026-01-01T00:15:00Z',
		prompt: 'hi',
		server_name: 'banbot-research',
		url: 'u',
		level: 'read'
	});
	assert.equal(ok?.prompt, 'hi');
	assert.equal(ok?.expiresAt, Date.parse('2026-01-01T00:15:00Z'));
	assert.equal(ok?.serverName, 'banbot-research');
	assert.equal(parseCode({ expires_at: '2026-01-01T00:15:00Z' }), undefined);
	assert.equal(parseCode({ prompt: 'x', expires_at: 'nope' }), undefined);
	assert.equal(parseCode(null), undefined);
});

test('countdown clamps at zero and formats m:ss', () => {
	const at = 1_000_000;
	assert.equal(remainingSeconds(at + 899_100, at), 900);
	assert.equal(remainingSeconds(at + 1, at), 1);
	assert.equal(remainingSeconds(at - 5, at), 0);
	assert.equal(formatCountdown(900), '15:00');
	assert.equal(formatCountdown(65), '1:05');
	assert.equal(formatCountdown(-3), '0:00');
});

test('token rows: status, ordering and malformed entries', () => {
	assert.equal(tokenStatus({ revoked: true, expired: true }), 'revoked');
	assert.equal(tokenStatus({ expired: true }), 'expired');
	assert.equal(tokenStatus({}), 'active');
	const rows = parseTokens({
		tokens: [
			{
				id: 'old',
				label: 'a',
				level: 'read',
				created: '2026-01-01T00:00:00Z',
				expires: '2026-02-01T00:00:00Z',
				expired: true
			},
			{
				id: 'new',
				label: 'b',
				level: 'trade',
				created: '2026-03-01T00:00:00Z',
				expires: '2026-04-01T00:00:00Z',
				last_used: '2026-03-02T00:00:00Z'
			},
			{ id: 'mid', label: 'c', created: '2026-02-01T00:00:00Z', expires: '2026-04-01T00:00:00Z' },
			null,
			{ label: 'no id' }
		]
	});
	assert.deepEqual(
		rows.map((r) => r.id),
		['new', 'mid', 'old']
	);
	assert.equal(rows[0].lastUsed, Date.parse('2026-03-02T00:00:00Z'));
	assert.equal(rows[1].lastUsed, undefined);
	assert.equal(rows[1].level, 'read');
	assert.equal(hasActiveConnection(rows), true);
	assert.equal(hasActiveConnection(rows.filter((r) => r.status !== 'active')), false);
	assert.deepEqual(parseTokens({}), []);
});

test('error codes map to a recovery-oriented kind', () => {
	assert.equal(connectErrorKind(403), 'forbidden');
	assert.equal(connectErrorKind(401, '401: password required'), 'password');
	assert.equal(connectErrorKind(401, 'invalid token'), 'auth');
	assert.equal(connectErrorKind(429), 'rate');
	assert.equal(connectErrorKind(409), 'off');
	assert.equal(connectErrorKind(400), 'bad_request');
	assert.equal(connectErrorKind(503), 'unavailable');
	assert.equal(connectErrorKind(500), 'generic');
});

test('hint dismissal is remembered per scope and tolerates broken storage', () => {
	const data = new Map();
	const storage = { getItem: (k) => data.get(k) ?? null, setItem: (k, v) => data.set(k, v) };
	assert.equal(hintDismissed(storage, 'dev:a'), false);
	dismissHint(storage, 'dev:a');
	assert.equal(hintDismissed(storage, 'dev:a'), true);
	assert.equal(hintDismissed(storage, 'live:1'), false);
	assert.ok([...data.keys()][0].startsWith(HINT_KEY));
	const broken = {
		getItem() {
			throw new Error('denied');
		},
		setItem() {
			throw new Error('denied');
		}
	};
	assert.equal(hintDismissed(broken, 'x'), false);
	assert.doesNotThrow(() => dismissHint(broken, 'x'));
	assert.equal(hintDismissed(undefined, 'x'), false);
});

test('live state helpers only judge what the server states explicitly', () => {
	assert.equal(realAccountOf({ real_account: true }), true);
	assert.equal(realAccountOf({ real_account: 'yes' }), undefined);
	assert.equal(realAccountOf(undefined), undefined);
	assert.equal(killSwitchOn({ on: true }), true);
	assert.equal(killSwitchOn({ on: 'true' }), false);
	assert.equal(killSwitchOn(null), false);
});

test('a string code in the body is the pairing code, not an HTTP status', () => {
	assert.equal(statusOf({ code: 'ABCD-1234' }), 200);
	assert.equal(statusOf({ code: 200 }), 200);
	assert.equal(statusOf({ code: 409 }), 409);
	assert.equal(statusOf({}), 200);
});

test('a live robot reports AI connections off with enabled: false (older ones with 404)', () => {
	assert.equal(liveMcpOff(true, { code: 200, enabled: false }), true);
	assert.equal(liveMcpOff(true, { code: 404 }), true);
	assert.equal(liveMcpOff(true, { code: 200, enabled: true }), false);
	assert.equal(liveMcpOff(true, { code: 500 }), false);
	assert.equal(liveMcpOff(false, { code: 404 }), false);
});
