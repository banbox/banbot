import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { outputPath, packages, render, symbolSetPath } from './gen-sdk-symbols.mjs';

test('the generated completion table matches the stable SDK symbol set', () => {
	const want = render(readFileSync(symbolSetPath, 'utf8'));
	assert.equal(
		readFileSync(outputPath, 'utf8'),
		want,
		'sdk_symbols.gen.ts is stale: run node scripts/gen-sdk-symbols.mjs'
	);
});

test('every listed package contributes symbols and no curated hint names a symbol the SDK lacks', () => {
	const generated = readFileSync(outputPath, 'utf8');
	for (const alias of Object.values(packages))
		assert.match(
			generated,
			new RegExp(`\\t${alias}: \\[\\n\\t\\t\\{ label`),
			`${alias} has no symbol`
		);
	const hints = readFileSync(new URL('../src/lib/dev/ban_hints.ts', import.meta.url), 'utf8');
	const curated = hints.slice(
		hints.indexOf('const banCompletions'),
		hints.indexOf('\tta: taCompletions')
	);
	for (const group of curated.split(/\n(?=\t\w+: \[)/).slice(1)) {
		const alias = group.match(/^\t(\w+): \[/)[1];
		const set = new Set(
			[...generated.matchAll(new RegExp(`\\t${alias}: \\[\\n([\\s\\S]*?)\\n\\t\\],`, 'g'))].flatMap(
				(m) => [...m[1].matchAll(/label: '(\w+)'/g)].map((x) => x[1])
			)
		);
		assert.ok(set.size, `curated group ${alias} is not an SDK package`);
		for (const [, label] of group.matchAll(/label: '(\w+)'/g))
			assert.ok(set.has(label), `${alias}.${label} is not in the stable SDK symbol set`);
	}
});
