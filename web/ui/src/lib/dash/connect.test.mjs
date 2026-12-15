import assert from 'node:assert/strict';
import test from 'node:test';
import {
	buildLoginBody,
	classifyLoginError,
	parseAuthOptions,
	decodeBase64Url,
	encodeConnectionCode,
	migrateTickets,
	normalizeBotUrl,
	parseConnectionCode,
	parseRetryAfter,
	retryRemaining,
	sameTicket,
	stripTicketSecrets
} from './connect.ts';

const b64 = (text) => Buffer.from(text).toString('base64url');
const code = (obj) => `banbot-connect:v1:${b64(JSON.stringify(obj))}`;

test('connection code round trips user, key and address', () => {
	const text = encodeConnectionCode({ u: 'bot', k: 'k-9f_Z+/=', h: 'http://1.2.3.4:8000' });
	assert.deepEqual(parseConnectionCode(text), {
		ok: true,
		username: 'bot',
		key: 'k-9f_Z+/=',
		host: 'http://1.2.3.4:8000'
	});
});

test('connection code tolerates whitespace, wrapped lines, padding and a missing address', () => {
	const raw = code({ u: ' ops ', k: 'secret' });
	const wrapped = `  ${raw.slice(0, 30)}\n${raw.slice(30)}  `;
	assert.deepEqual(parseConnectionCode(wrapped), {
		ok: true,
		username: 'ops',
		key: 'secret',
		host: ''
	});
	assert.equal(parseConnectionCode(raw + '==').ok, true);
});

test('connection code keeps non ASCII values and normalizes the address', () => {
	const r = parseConnectionCode(code({ u: '机器人', k: 'ключ', h: 'Example.COM:8000/' }));
	assert.deepEqual(r, {
		ok: true,
		username: '机器人',
		key: 'ключ',
		host: 'http://example.com:8000'
	});
	assert.equal(parseConnectionCode(code({ u: 'a', k: 'b', h: 'ftp://x' })).host, '');
	assert.equal(parseConnectionCode(code({ u: 'a', k: 'b', h: 42 })).host, '');
});

test('connection code rejects malformed input with a reason', () => {
	const reason = (x) => parseConnectionCode(x).reason;
	assert.equal(reason(''), 'empty');
	assert.equal(reason('   \n '), 'empty');
	assert.equal(reason(null), 'empty');
	assert.equal(reason('hello'), 'prefix');
	assert.equal(reason('banbot-connect:v2:' + b64('{}')), 'version');
	assert.equal(reason('banbot-connect:'), 'version');
	assert.equal(reason('banbot-connect:v1:'), 'base64');
	assert.equal(reason('banbot-connect:v1:@@@@'), 'base64');
	assert.equal(reason('banbot-connect:v1:abcde'), 'base64'); // length % 4 == 1: truncated
	assert.equal(reason('banbot-connect:v1:' + b64('not json')), 'json');
	assert.equal(reason('banbot-connect:v1:' + b64('[1,2]')), 'json');
	assert.equal(reason('banbot-connect:v1:' + b64('null')), 'json');
	assert.equal(reason(code({ u: 'a' })), 'fields');
	assert.equal(reason(code({ k: 'a' })), 'fields');
	assert.equal(reason(code({ u: '', k: 'a' })), 'fields');
	assert.equal(reason(code({ u: 'a', k: 1 })), 'fields');
});

test('truncated or corrupted base64 never throws', () => {
	const full = code({ u: 'bot', k: 'secret', h: 'http://x:1' });
	for (let i = 18; i < full.length; i += 3) {
		const r = parseConnectionCode(full.slice(0, i));
		assert.equal(typeof r.ok, 'boolean');
	}
	assert.doesNotThrow(() => decodeBase64Url('/w')); // invalid utf-8 yields null, not a throw
	assert.equal(decodeBase64Url('_w'), null);
});

test('address normalization adds a scheme, lowercases and trims', () => {
	assert.equal(normalizeBotUrl('1.2.3.4:8000'), 'http://1.2.3.4:8000');
	assert.equal(normalizeBotUrl('  HTTP://Example.COM:8000/  '), 'http://example.com:8000');
	assert.equal(normalizeBotUrl('https://bot.example.com'), 'https://bot.example.com');
	assert.equal(normalizeBotUrl('localhost:8000'), 'http://localhost:8000');
	assert.equal(normalizeBotUrl('bot.example.com'), 'http://bot.example.com');
	assert.equal(normalizeBotUrl('http://[::1]:8000/'), 'http://[::1]:8000');
});

test('address normalization keeps a proxy path but drops query, hash and credentials', () => {
	assert.equal(normalizeBotUrl('https://host/bot1///'), 'https://host/bot1');
	assert.equal(normalizeBotUrl('http://u:p@host:81/x?y=1#z'), 'http://host:81/x');
	assert.equal(normalizeBotUrl('http://host:80'), 'http://host');
});

test('address normalization rejects non http addresses and blanks', () => {
	for (const bad of [
		'',
		'   ',
		null,
		undefined,
		'ftp://host',
		'javascript:alert(1)',
		'mailto:a@b.c',
		'http://',
		'a b',
		'http://host name',
		'file:///etc/passwd'
	]) {
		assert.equal(normalizeBotUrl(bad), null, String(bad));
	}
});

test('login errors read the shared JSON error envelope', () => {
	const envelope = (code, message) => ({ error: { code, message } });
	assert.deepEqual(
		classifyLoginError(403, envelope('forbidden', 'captcha_required: complete the verification')),
		{ kind: 'captcha_required' }
	);
	assert.deepEqual(
		classifyLoginError(401, envelope('unauthorized', 'invalid username or password')),
		{
			kind: 'invalid_credentials'
		}
	);
});

test('login errors map status and plain text bodies to a kind', () => {
	assert.deepEqual(classifyLoginError(403, 'captcha_required: complete the verification'), {
		kind: 'captcha_required'
	});
	assert.deepEqual(classifyLoginError(403, 'captcha_failed: bad token'), {
		kind: 'captcha_failed'
	});
	assert.deepEqual(classifyLoginError(503, 'captcha_unavailable: verifier down'), {
		kind: 'captcha_unavailable'
	});
	assert.deepEqual(classifyLoginError(401, 'invalid username or password'), {
		kind: 'invalid_credentials'
	});
	assert.deepEqual(classifyLoginError(401, ''), { kind: 'invalid_credentials' });
	assert.equal(classifyLoginError(undefined, '').kind, 'unreachable');
	assert.equal(classifyLoginError(0, undefined).kind, 'unreachable');
	assert.deepEqual(classifyLoginError(500, 'boom'), { kind: 'unknown', detail: 'boom' });
	assert.deepEqual(classifyLoginError(404, ''), { kind: 'unknown', detail: undefined });
});

test('captcha markers win over the status code and work inside JSON messages', () => {
	assert.equal(classifyLoginError(401, 'captcha_failed: x').kind, 'captcha_failed');
	assert.equal(classifyLoginError(400, { msg: 'captcha_required: x' }).kind, 'captcha_required');
	assert.equal(classifyLoginError(429, 'captcha_required').kind, 'captcha_required');
});

test('rate limit prefers the Retry-After header, then the body, then a default', () => {
	assert.deepEqual(classifyLoginError(429, 'too many attempts, retry after 42 seconds', '17'), {
		kind: 'rate_limited',
		retryAfter: 17
	});
	assert.deepEqual(classifyLoginError(429, 'too many attempts, retry after 42 seconds'), {
		kind: 'rate_limited',
		retryAfter: 42
	});
	assert.deepEqual(classifyLoginError(429, 'too many attempts, retry after 42 seconds', 'soon'), {
		kind: 'rate_limited',
		retryAfter: 42
	});
	assert.deepEqual(classifyLoginError(429, '', null), { kind: 'rate_limited', retryAfter: 30 });
	assert.deepEqual(classifyLoginError(429, '', '0'), { kind: 'rate_limited', retryAfter: 30 });
	assert.equal(classifyLoginError(429, '', '999999').retryAfter, 3600);
	assert.equal(
		classifyLoginError(200, 'too many attempts, retry after 5 seconds').kind,
		'rate_limited'
	);
});

test('Retry-After only accepts whole seconds', () => {
	assert.equal(parseRetryAfter('12'), 12);
	assert.equal(parseRetryAfter(' 12 '), 12);
	assert.equal(parseRetryAfter('1.5'), undefined);
	assert.equal(parseRetryAfter('-3'), undefined);
	assert.equal(parseRetryAfter('Wed, 21 Oct 2026 07:28:00 GMT'), undefined);
	assert.equal(parseRetryAfter(null), undefined);
});

test('countdown rounds up and never goes negative', () => {
	assert.equal(retryRemaining(10_000, 0), 10);
	assert.equal(retryRemaining(10_000, 9_001), 1);
	assert.equal(retryRemaining(10_000, 10_000), 0);
	assert.equal(retryRemaining(10_000, 12_000), 0);
	assert.equal(retryRemaining(NaN, 0), 0);
});

test('saved tickets lose the plaintext password but keep everything else', () => {
	const old = {
		url: 'http://h',
		user_name: 'u',
		password: 'pw',
		token: 't',
		accounts: { main: 'admin' }
	};
	assert.deepEqual(stripTicketSecrets(old), {
		url: 'http://h',
		user_name: 'u',
		token: 't',
		accounts: { main: 'admin' }
	});
	assert.equal(old.password, 'pw'); // input untouched
	const fresh = { url: 'http://h', user_name: 'v' };
	const r = migrateTickets([old, fresh]);
	assert.equal(r.changed, true);
	assert.equal(
		r.tickets.some((t) => 'password' in t),
		false
	);
	assert.equal(migrateTickets([fresh]).changed, false);
	assert.equal(migrateTickets([]).changed, false);
	assert.equal(migrateTickets([{ url: 'x', user_name: 'y', password: '' }]).changed, true);
});

test('the same bot and user match regardless of slash and case', () => {
	assert.equal(
		sameTicket({ url: 'http://H:8000/', user_name: 'a' }, { url: 'http://h:8000', user_name: 'a' }),
		true
	);
	assert.equal(
		sameTicket({ url: 'http://h:8000', user_name: 'a' }, { url: 'http://h:8000', user_name: 'b' }),
		false
	);
});

test('auth_options with captcha pow', () => {
	const r = parseAuthOptions({
		captcha: 'pow',
		turnstile: { enabled: false, site_key: '' },
		pow: { enabled: true, max_number: 60000 }
	});
	assert.equal(r.captcha, 'pow');
	assert.deepEqual(r.pow, { enabled: true, maxNumber: 60000 });
	assert.equal(r.turnstile.enabled, false);
	assert.equal(r.isBot, true);
	assert.equal(r.reachable, true);
	assert.equal(parseAuthOptions({ captcha: 'pow' }).pow.maxNumber, 300000);
	assert.equal(parseAuthOptions({ captcha: 'pow', pow: { enabled: false } }).captcha, 'none');
});

test('auth_options with captcha turnstile needs a site key', () => {
	const r = parseAuthOptions({
		captcha: 'turnstile',
		turnstile: { enabled: true, site_key: 'abc' },
		pow: { enabled: false, max_number: 300000 }
	});
	assert.equal(r.captcha, 'turnstile');
	assert.deepEqual(r.turnstile, { enabled: true, siteKey: 'abc' });
	assert.equal(r.pow.enabled, false);
	assert.equal(
		parseAuthOptions({ captcha: 'turnstile', turnstile: { enabled: true, site_key: '' } }).captcha,
		'none'
	);
});

test('auth_options with captcha none or an unknown value', () => {
	assert.equal(
		parseAuthOptions({ captcha: 'none', turnstile: { enabled: true, site_key: 'abc' } }).captcha,
		'none'
	);
	// unknown value falls back to the legacy turnstile flag
	assert.equal(
		parseAuthOptions({ captcha: 'weird', turnstile: { enabled: true, site_key: 'abc' } }).captcha,
		'turnstile'
	);
	assert.equal(
		parseAuthOptions({ captcha: 7, turnstile: { enabled: false, site_key: '' } }).captcha,
		'none'
	);
});

test('older bots without a captcha field use turnstile.enabled', () => {
	assert.equal(
		parseAuthOptions({ turnstile: { enabled: true, site_key: 'k' } }).captcha,
		'turnstile'
	);
	assert.equal(parseAuthOptions({ turnstile: { enabled: true, site_key: '' } }).captcha, 'none');
	const off = parseAuthOptions({ turnstile: { enabled: false, site_key: '' } });
	assert.equal(off.captcha, 'none');
	assert.equal(off.isBot, true);
});

test('auth_options bodies that are not a bot answer', () => {
	for (const body of [null, undefined, 'Cannot GET', 42, [], {}, { turnstile: 1 }.x]) {
		const r = parseAuthOptions(body);
		assert.equal(r.isBot, false);
		assert.equal(r.captcha, 'none');
		assert.equal(r.reachable, true);
	}
	// malformed nested fields never throw
	const r = parseAuthOptions({ captcha: 'pow', pow: 'x', turnstile: [1] });
	assert.equal(r.captcha, 'pow');
	assert.equal(r.pow.maxNumber, 300000);
	assert.equal(parseAuthOptions({ captcha: 'pow', pow: { max_number: -3 } }).pow.maxNumber, 300000);
});

test('login body carries pow_token or turnstile_token by captcha type', () => {
	assert.deepEqual(buildLoginBody('u', 'p'), { username: 'u', password: 'p' });
	assert.deepEqual(buildLoginBody('u', 'p', { pow: 'AAA=' }), {
		username: 'u',
		password: 'p',
		pow_token: 'AAA='
	});
	assert.deepEqual(buildLoginBody('u', 'p', { turnstile: 'tok' }), {
		username: 'u',
		password: 'p',
		turnstile_token: 'tok'
	});
	assert.deepEqual(buildLoginBody('u', 'p', { pow: '', turnstile: '' }), {
		username: 'u',
		password: 'p'
	});
});
