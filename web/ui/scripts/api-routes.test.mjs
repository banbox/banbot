import assert from 'node:assert/strict';
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';

// Every API path literal the UI requests (getApi/postApi on the developer side, getAccApi/postAccApi on a live
// account) is a route of the backend: an operation of the generated table (api.gen.ts), or a handler registered
// by hand in web/ (multipart upload, SSE, kline data), found by its quoted path there.

const root = new URL('..', import.meta.url).pathname;
const goRoot = join(root, '..');

function walk(dir, out = []) {
	for (const name of readdirSync(dir)) {
		const path = join(dir, name);
		if (statSync(path).isDirectory()) walk(path, out);
		else out.push(path);
	}
	return out;
}

const generated = new Set(
	[...readFileSync(join(root, 'src/lib/api.gen.ts'), 'utf8').matchAll(/path: '([^']+)'/g)].map(
		(m) => m[1]
	)
);
const goSource = walk(goRoot)
	.filter((f) => f.endsWith('.go') && !f.endsWith('_test.go') && !f.includes('/ui/'))
	.map((f) => readFileSync(f, 'utf8'))
	.join('\n');

function requests() {
	const found = new Map();
	for (const file of walk(join(root, 'src'))) {
		if (!/\.(ts|svelte)$/.test(file) || /paraglide|\.gen\.ts|\.test\./.test(file)) continue;
		const text = readFileSync(file, 'utf8');
		for (const m of text.matchAll(
			/\b(getApi|postApi|getAccApi|postAccApi)\(\s*(['"`])([^'"`]+)\2/g
		)) {
			const path = m[3].split('?')[0];
			if (path.includes('${')) continue; // composed at run time: checked through its literal pieces below
			found.set(`${m[1].includes('Acc') ? 'live' : 'dev'} ${path}`, file);
		}
	}
	return found;
}

test('every literal API path the UI requests exists in the backend', () => {
	const missing = [];
	for (const [key, file] of requests()) {
		const [side, path] = key.split(' ');
		const full = (side === 'live' ? '/api/bot' : '/api') + path;
		if (generated.has(full)) continue;
		// hand registered routes: the path inside its group (/dev, /kline, /bot) appears quoted in the Go sources
		const rest = path.replace(/^\/(dev|kline)\//, '/').replace(/\/$/, '');
		if (goSource.includes(`"${rest}"`) || goSource.includes(`"${rest}/`)) continue;
		missing.push(`${key} (${file.slice(root.length)})`);
	}
	assert.deepEqual(missing, []);
});

test('the deploy page composes its routes from /dev/deploy, which the backend serves', () => {
	for (const tail of ['options', 'run', 'runs', 'preview', 'live-preview'])
		assert.ok(goSource.includes(`"/deploy/${tail}"`) || goSource.includes(`"/${tail}"`), tail);
});
