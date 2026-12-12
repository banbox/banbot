import assert from 'node:assert/strict';
import test from 'node:test';
import {
	buildExportRequest,
	closeNeedsConfirm,
	defaultExportForm,
	fmtBytes,
	normalizeBuildStatus,
	parsePort,
	resolveDownloadUrl,
	validateExportForm
} from './export-package.ts';

test('default form targets Linux amd64 on port 8000 with trade role and no secrets', () => {
	const body = buildExportRequest(defaultExportForm());
	assert.deepEqual(body, {
		os: 'linux',
		arch: 'amd64',
		port: 8000,
		username: 'bot',
		role: 'trade',
		include_secrets: false,
		captcha: 'pow'
	});
});

test('optional host is sent when filled, turnstile only with the turnstile option', () => {
	const form = {
		...defaultExportForm(),
		serverHost: ' bot.example.com ',
		tsSiteKey: ' sk ',
		tsSecretKey: ' sec ',
		includeSecrets: true,
		captcha: 'turnstile',
		os: 'windows',
		arch: 'arm64'
	};
	assert.deepEqual(buildExportRequest(form), {
		os: 'windows',
		arch: 'arm64',
		port: 8000,
		username: 'bot',
		role: 'trade',
		include_secrets: true,
		captcha: 'turnstile',
		server_host: 'bot.example.com',
		turnstile: { site_key: 'sk', secret_key: 'sec' }
	});
});

test('validation flags bad port, blank or spaced username and half filled turnstile', () => {
	const ok = defaultExportForm();
	assert.deepEqual(validateExportForm(ok), {});
	for (const port of ['', '0', '65536', '80a', '-1', '8 000', '1.5'])
		assert.equal(validateExportForm({ ...ok, port }).port, 'port', port);
	for (const port of ['1', '65535', ' 8000 '])
		assert.equal(validateExportForm({ ...ok, port }).port, undefined, port);
	assert.equal(validateExportForm({ ...ok, username: '  ' }).username, 'username');
	assert.equal(validateExportForm({ ...ok, username: 'a b' }).username, 'username');
	const ts = { ...ok, captcha: 'turnstile' };
	assert.equal(validateExportForm(ts).turnstile, 'both');
	assert.equal(validateExportForm({ ...ts, tsSiteKey: 'x' }).turnstile, 'both');
	assert.equal(validateExportForm({ ...ts, tsSecretKey: 'x' }).turnstile, 'both');
	assert.equal(
		validateExportForm({ ...ts, tsSiteKey: 'x', tsSecretKey: 'y' }).turnstile,
		undefined
	);
	// keys typed under Turnstile are ignored once another option is selected
	assert.equal(validateExportForm({ ...ok, tsSiteKey: 'x' }).turnstile, undefined);
	assert.equal(parsePort('08000'), 8000);
});

test('build status is normalized and cancellation is recognized', () => {
	assert.deepEqual(
		normalizeBuildStatus({ state: 'building', progress: 0.4, message: 'compiling' }),
		{
			state: 'building',
			progress: 0.4,
			message: 'compiling',
			error: '',
			cancelled: false,
			fileName: '',
			size: 0,
			downloadUrl: ''
		}
	);
	assert.equal(normalizeBuildStatus({ state: 'failed', error: 'cancelled' }).cancelled, true);
	assert.equal(normalizeBuildStatus({ state: 'failed', error: 'disk full' }).cancelled, false);
	assert.equal(normalizeBuildStatus({ state: 'building', error: 'cancelled' }).cancelled, false);
	assert.equal(
		normalizeBuildStatus({
			state: 'ready',
			progress: 7,
			size: 1234,
			file_name: 'a.zip',
			download_url: '/x'
		}).progress,
		1
	);
	assert.equal(normalizeBuildStatus({ state: 'weird', progress: -1 }).state, 'building');
	assert.equal(normalizeBuildStatus(null).progress, 0);
});

test('sizes and download addresses', () => {
	assert.equal(fmtBytes(0), '');
	assert.equal(fmtBytes(512), '512 B');
	assert.equal(fmtBytes(1536), '1.5 KB');
	assert.equal(fmtBytes(48_234_496), '46.0 MB');
	assert.equal(fmtBytes(300 * 1024 * 1024), '300 MB');
	assert.equal(
		resolveDownloadUrl('http://localhost:8000/', '/api/dev/f?id=1'),
		'http://localhost:8000/api/dev/f?id=1'
	);
	assert.equal(resolveDownloadUrl('', '/api/dev/f'), '/api/dev/f');
	assert.equal(resolveDownloadUrl('http://h', 'https://cdn/x.zip'), 'https://cdn/x.zip');
	assert.equal(resolveDownloadUrl('http://h', ''), '');
});

test('closing asks for confirmation while building or when the key was neither copied nor downloaded', () => {
	const s = { hasAccess: true, building: false, keyCopied: false, downloaded: false };
	assert.equal(closeNeedsConfirm(s), 'key');
	assert.equal(closeNeedsConfirm({ ...s, keyCopied: true }), null);
	assert.equal(closeNeedsConfirm({ ...s, downloaded: true }), null);
	assert.equal(closeNeedsConfirm({ ...s, building: true, keyCopied: true }), 'building');
	assert.equal(closeNeedsConfirm({ ...s, hasAccess: false }), null);
});

test('captcha option decides the captcha field and whether the turnstile object is sent', () => {
	const keys = { ...defaultExportForm(), tsSiteKey: 'sk', tsSecretKey: 'sec' };
	const pow = buildExportRequest({ ...keys, captcha: 'pow' });
	assert.equal(pow.captcha, 'pow');
	assert.equal('turnstile' in pow, false);
	const none = buildExportRequest({ ...keys, captcha: 'none' });
	assert.equal(none.captcha, 'none');
	assert.equal('turnstile' in none, false);
	const ts = buildExportRequest({ ...keys, captcha: 'turnstile' });
	assert.equal(ts.captcha, 'turnstile');
	assert.deepEqual(ts.turnstile, { site_key: 'sk', secret_key: 'sec' });
});
