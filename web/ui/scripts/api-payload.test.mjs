import assert from 'node:assert/strict';
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';

// Operations answer with their bare output object and getApi/postApi spread it into the result. A call site
// that reads `result.data` of an operation whose output has no `data` member therefore always sees undefined
// (and reports a failed request): it must wrap the call in withData.

const root = new URL('..', import.meta.url).pathname;
const gen = readFileSync(join(root, 'src/lib/api.gen.ts'), 'utf8');

const outputs = new Map(
	[...gen.matchAll(/^export type (\w+Output) = (.*);$/gm)].map((m) => [m[1], m[2]])
);
const paths = new Map(
	[...gen.matchAll(/^\t(\w+): \{ method: '(\w+)', path: '\/api([^']+)'/gm)].map((m) => [
		m[1],
		`${m[2]} ${m[3]}`
	])
);
const routeOutput = new Map(
	[...gen.matchAll(/^\t(\w+): \{ input: \w+; output: (\w+) \};$/gm)].map((m) => [
		paths.get(m[1]),
		outputs.get(m[2])
	])
);

/** Whether an object type literal has a top-level member named data. */
function hasData(type) {
	let depth = 0;
	for (const [token] of type.matchAll(/[{}<>]|\bdata\??:/g)) {
		if (token === '{' || token === '<') depth++;
		else if (token === '}' || token === '>') depth--;
		else if (depth === 1) return true;
	}
	return false;
}

function walk(dir, out = []) {
	for (const name of readdirSync(dir)) {
		const path = join(dir, name);
		if (statSync(path).isDirectory()) {
			if (name !== 'paraglide') walk(path, out);
		} else if (/\.(svelte|ts)$/.test(name) && !/\.(d|gen)\.ts$/.test(name)) out.push(path);
	}
	return out;
}

test('operation replies are read through withData, not as result.data', () => {
	assert.ok(routeOutput.size > 50, 'the generated route table was not parsed');
	const wrong = [];
	for (const file of walk(join(root, 'src'))) {
		const source = readFileSync(file, 'utf8');
		const consts = new Map(
			[...source.matchAll(/const (\w+) = '(\/[^']*)';/g)].map((m) => [m[1], m[2]])
		);
		const calls = /const (\w+) = await (getApi|postApi)\(\s*(?:'([^']+)'|`([^`]+)`)/g;
		for (const match of source.matchAll(calls)) {
			const [, name, caller, literal, template] = match;
			const method = caller === 'getApi' ? 'GET' : 'POST';
			const url = literal ?? template.replace(/\$\{(\w+)\}/g, (all, key) => consts.get(key) ?? all);
			// ${kind} and the like expand to one of several routes: check each.
			const route = new RegExp(`^${method} ${url.replace(/\$\{\w+\}/g, '(start|stop)')}$`);
			const candidates = [...routeOutput.keys()].filter((key) => route.test(key ?? ''));
			const rest = source.slice(match.index + match[0].length, match.index + match[0].length + 900);
			const scope = rest.split(new RegExp(`(?:const|let) ${name}\\b`))[0];
			if (!new RegExp(`\\b${name}\\??\\.data\\b`).test(scope)) continue;
			for (const path of candidates) {
				const type = routeOutput.get(path);
				if (type?.startsWith('{') && !hasData(type))
					wrong.push(`${file.slice(root.length)}: ${path} has no data member`);
			}
		}
	}
	assert.deepEqual(wrong, []);
});
