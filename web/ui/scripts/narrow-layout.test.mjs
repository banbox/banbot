import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const read = (path) => readFileSync(new URL(path, import.meta.url), 'utf8');

test('a hidden tooltip bubble takes no layout width', () => {
	const tip = read('../src/lib/ui/Tip.svelte');
	assert.match(tip, /\.bb-tip:not\(:hover, :focus-within\)::before[\s\S]*?display: none;/);
});

test('script example prompts wrap their buttons instead of squeezing the sentence', () => {
	const manager = read('../src/lib/script/ScriptManager.svelte');
	assert.match(manager, /flex-wrap items-center justify-end/);
	assert.match(manager, /basis-48 wrap-anywhere/);
});

test('a phone sees the status and pause control of a strategy job under its pair', () => {
	const page = read('../src/routes/dash/strat_job/+page.svelte');
	assert.match(
		page,
		/<div class="md:hidden[^"]*">\s*\{@render jobState\(control\)\}\s*\{@render jobActions\(item, control\)\}/
	);
	// the columns they replace are not drawn twice
	assert.match(page, /<th class="max-md:hidden">\{m\.status\(\)\}<\/th>/);
	assert.match(page, /<th class="w-0 max-md:hidden">/);
});
