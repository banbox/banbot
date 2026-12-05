import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const read = (path) => readFileSync(new URL(path, import.meta.url), 'utf8');

test('navigation uses the same developer menu items on desktop and mobile and unique dashboard routes', () => {
  const dev = read('../src/routes/(dev)/+layout.svelte');
  const dash = read('../src/routes/dash/+layout.svelte');
  const paths = (source, field) =>
    [...source.matchAll(new RegExp(field + ": localizeHref\\('([^']+)'\\)", 'g'))].map((match) => match[1]);

  assert.deepEqual(paths(dev, 'href'), [
    '/', '/strategy', '/backtest', '/optimize', '/factor', '/data', '/data/series', '/data/series?view=export',
    '/data/diagnostics', '/data/diagnostics/audit', '/trade', '/tasks', '/setting', '/agent',
  ]);
  assert.equal([...dev.matchAll(/#each menuGroups as/g)].length, 2);
  assert.deepEqual(paths(dash, 'path'), [
    '/dash/board', '/dash/strat_job', '/dash/order', '/dash/exec', '/dash/risk', '/dash/factor',
    '/dash/approvals', '/dash/inspect', '/dash/audit', '/dash/log', '/dash/kline', '/dash/series',
    '/dash/perf', '/dash/setting', '/dash/agent', '/dash/rebate', '/dash/tool',
  ]);
});

test('the palette includes round-two navigation and workflow entry points', () => {
  const catalog = read('../src/lib/palette/catalog.ts');
  for (const route of [
    '/', '/setting', '/tasks', '/trade', '/data/series', '/data/series?view=export', '/data/diagnostics', '/data/diagnostics/audit',
    '/factor', '/backtest/compare', '/backtest/new', '/agent',
    '/dash/exec', '/dash/approvals', '/dash/inspect', '/dash/agent',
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
      assert.ok(typeof catalog[key] === 'string' && catalog[key].trim(), `${locale} missing value for ${key}`);
    }
    return keys.sort();
  });
  assert.deepEqual(...keysByLocale);
});
