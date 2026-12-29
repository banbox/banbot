import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const read = (path) => readFileSync(new URL(path, import.meta.url), 'utf8');

test('both shells register grouped navigation with unique routes on the shared AppShell', () => {
	const dev = read('../src/routes/(dev)/+layout.svelte');
	const dash = read('../src/routes/dash/+layout.svelte');
	const paths = (source) =>
		[...source.matchAll(/href: localizeHref\('([^']+)'\)/g)].map((match) => match[1]);

	assert.deepEqual(paths(dev), [
		'/',
		'/strategy',
		'/backtest',
		'/optimize',
		'/factor',
		'/script',
		'/data',
		'/data/series',
		'/data/diagnostics',
		'/kline',
		'/trade',
		'/tasks',
		'/bots',
		'/setting',
		'/agent',
		'/ai'
	]);
	assert.deepEqual(paths(dash), [
		'/dash/board',
		'/dash/strat_job',
		'/dash/order',
		'/dash/perf',
		'/dash/factor',
		'/dash/exec',
		'/dash/risk',
		'/dash/advice',
		'/dash/approvals',
		'/dash/tool',
		'/dash/rebate',
		'/dash/kline',
		'/dash/series',
		'/dash/script',
		'/dash/inspect',
		'/dash/audit',
		'/dash/log',
		'/dash/setting',
		'/dash/agent',
		'/dash/ai',
		'/dash/ai/safety',
		'/'
	]);
	for (const source of [dev, dash]) {
		assert.match(source, /<AppShell\s+groups=\{navGroups\}/);
		assert.equal(new Set(paths(source)).size, paths(source).length);
	}
	// 导出与审计由页面内的标签页承接
	assert.match(read('../src/routes/(dev)/data/series/+page.svelte'), /view=export|'export'/);
	assert.match(read('../src/routes/(dev)/data/diagnostics/+layout.svelte'), /diagnostics\/audit/);
});

test('the palette includes round-two navigation and workflow entry points', () => {
	const catalog = read('../src/lib/palette/catalog.ts');
	for (const route of [
		'/',
		'/setting',
		'/tasks',
		'/trade',
		'/bots',
		'/data/series',
		'/data/series?view=export',
		'/data/diagnostics',
		'/data/diagnostics/audit',
		'/factor',
		'/backtest/compare',
		'/backtest/new',
		'/agent',
		'/dash/exec',
		'/dash/approvals',
		'/dash/inspect',
		'/dash/agent'
	]) {
		assert.ok(catalog.includes(`'${route}'`), route);
	}
	assert.match(catalog, /\['\/dash\/exec', m\.exec_title, m\.version\]/);
});

test('English and Chinese message catalogs have the same unique, nonempty keys', () => {
	const keysByLocale = ['en-US', 'zh-CN'].map((locale) => {
		const raw = read(`../messages/${locale}.json`);
		const catalog = JSON.parse(raw);
		const keys = [...raw.matchAll(/^\s*"([^"]+)"\s*:/gm)].map((match) => match[1]);
		assert.equal(new Set(keys).size, keys.length, `${locale} duplicate message keys`);
		for (const key of keys) {
			assert.ok(
				typeof catalog[key] === 'string' && catalog[key].trim(),
				`${locale} missing value for ${key}`
			);
		}
		return keys.sort();
	});
	assert.deepEqual(...keysByLocale);
});
