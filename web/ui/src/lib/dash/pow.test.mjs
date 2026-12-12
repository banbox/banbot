import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import test from 'node:test';
import {
	decodePowToken,
	encodePowToken,
	parseChallenge,
	localExpiry,
	parseExpires,
	sha256Hex,
	solveSync,
	POW_MAX_NUMBER_CAP
} from './pow.ts';

const node = (text) => createHash('sha256').update(text).digest('hex');
const mk = (salt, n, maxnumber = 5000) => ({
	algorithm: 'SHA-256',
	challenge: node(salt + String(n)),
	maxnumber,
	salt,
	signature: 'sig'
});

test('sha256 matches node:crypto on empty, short, boundary and non ASCII input', () => {
	const inputs = [
		'',
		'a',
		'abc',
		'hello world',
		'中文测试，哈希。',
		'emoji \u{1F600} mixed',
		'x'.repeat(1000)
	];
	for (const n of [0, 1, 54, 55, 56, 57, 62, 63, 64, 65, 119, 120, 127, 128, 129])
		inputs.push('a'.repeat(n));
	for (const text of inputs)
		assert.equal(sha256Hex(text), node(text), `length ${Buffer.byteLength(text)}`);
	const bin = randomBytes(300);
	assert.equal(sha256Hex(bin), createHash('sha256').update(bin).digest('hex'));
});

test('solveSync finds the number for salts around every block boundary', () => {
	// total message length = salt + digits crosses 55/56/63/64/65 and 119/120/128 bytes
	for (let saltLen = 40; saltLen <= 135; saltLen++) {
		for (const n of [0, 7, 99, 100, 4999]) {
			const salt = 'k'.repeat(saltLen - 1) + '?';
			assert.equal(solveSync(mk(salt, n)), n, `saltLen ${saltLen} n ${n}`);
		}
	}
});

test('solveSync handles digit count rollover and the full 300000 range', () => {
	for (const n of [9, 10, 99, 100, 999, 1000, 9999, 10000, 99999, 100000, 299999, 300000]) {
		const salt = randomBytes(16).toString('hex') + '?expires=1900000000&';
		assert.equal(solveSync(mk(salt, n, 300000)), n, `n ${n}`);
	}
});

test('solveSync respects from/to and reports no solution', () => {
	const salt = 'abcd?expires=1&';
	const ch = mk(salt, 1234, 5000);
	assert.equal(solveSync(ch, 1234, 1234), 1234);
	assert.equal(solveSync(ch, 0, 1233), null);
	assert.equal(solveSync(ch, 1235, 5000), null);
	assert.equal(solveSync(ch, 1000, 99999), 1234); // to is clamped to maxnumber
	assert.equal(solveSync({ ...ch, challenge: '0'.repeat(64) }), null);
	assert.equal(solveSync({ ...ch, challenge: 'xyz' }), null);
});

test('solveSync with non ASCII salt hashes UTF-8 bytes', () => {
	const salt = '盐值\u{1F9C2}?expires=1&';
	assert.equal(solveSync(mk(salt, 321)), 321);
});

test('encodePowToken round trips and is standard padded base64', () => {
	const ch = {
		algorithm: 'SHA-256',
		challenge: 'ab'.repeat(32),
		maxnumber: 10,
		salt: 'ff?expires=5&',
		signature: 'sig'
	};
	for (const n of [0, 1, 300000]) {
		const t = encodePowToken(ch, n);
		assert.match(t, /^[A-Za-z0-9+/]+={0,2}$/);
		assert.equal(t.length % 4, 0);
		assert.deepEqual(JSON.parse(Buffer.from(t, 'base64').toString('utf8')), {
			algorithm: 'SHA-256',
			challenge: ch.challenge,
			number: n,
			salt: ch.salt,
			signature: 'sig'
		});
		assert.deepEqual(decodePowToken(t), {
			algorithm: 'SHA-256',
			challenge: ch.challenge,
			number: n,
			salt: ch.salt,
			signature: 'sig'
		});
	}
});

test('encodePowToken is safe for non ASCII fields', () => {
	const ch = {
		algorithm: 'SHA-256',
		challenge: 'cd'.repeat(32),
		maxnumber: 10,
		salt: '盐\u{1F600}?expires=5&',
		signature: '签名'
	};
	const t = encodePowToken(ch, 42);
	assert.equal(JSON.parse(Buffer.from(t, 'base64').toString('utf8')).salt, ch.salt);
	assert.equal(decodePowToken(t).signature, '签名');
	assert.equal(decodePowToken('not base64 !!'), null);
});

test('parseExpires accepts the salt format and rejects everything else', () => {
	assert.equal(parseExpires('abcdef?expires=1767225600&'), 1767225600);
	assert.equal(parseExpires('abcdef?expires=1767225600'), 1767225600);
	assert.equal(parseExpires('abcdef?x=1&expires=99&'), 99);
	for (const bad of [
		'',
		'abcdef',
		'abcdef?',
		'abcdef?expires=',
		'abcdef?expires=abc&',
		'abcdef?expires=-5&',
		'abcdef?expires=0&',
		'abcdef?expires=1e9&',
		'abcdef?expires=12345678901234&',
		'abcdef?Expires=5&',
		'abcdef?xexpires=5&',
		'expires=5',
		null,
		undefined,
		42,
		{}
	]) {
		assert.equal(parseExpires(bad), null, String(bad));
	}
});

test('parseChallenge validates the server response', () => {
	const ok = {
		algorithm: 'SHA-256',
		challenge: 'a'.repeat(64),
		maxnumber: 300000,
		salt: 'ab?expires=9&',
		signature: 'ff'
	};
	assert.deepEqual(parseChallenge(ok), ok);
	assert.equal(parseChallenge({ ...ok, extra: 1 })?.maxnumber, 300000);
	for (const bad of [
		null,
		[],
		'x',
		{ ...ok, algorithm: 'SHA-1' },
		{ ...ok, challenge: 'A'.repeat(64) },
		{ ...ok, challenge: 'a'.repeat(63) },
		{ ...ok, maxnumber: -1 },
		{ ...ok, maxnumber: 1.5 },
		{ ...ok, maxnumber: '3' },
		{ ...ok, maxnumber: POW_MAX_NUMBER_CAP + 1 },
		{ ...ok, salt: '' },
		{ ...ok, signature: 5 }
	]) {
		assert.equal(parseChallenge(bad), null);
	}
});

test('localExpiry subtracts the margin and survives a skewed clock', () => {
	const now = 1_800_000_000_000;
	assert.equal(localExpiry(`ab?expires=${now / 1000 + 120}&`, now), now + 110_000);
	assert.equal(localExpiry('ab', now), now + 110_000);
	assert.equal(localExpiry(`ab?expires=${now / 1000 - 5}&`, now), now + 110_000); // client clock ahead
	assert.equal(localExpiry(`ab?expires=${now / 1000 + 86400}&`, now), now + 110_000); // client clock behind
	assert.equal(localExpiry(`ab?expires=${now / 1000 + 30}&`, now), now + 20_000);
});
