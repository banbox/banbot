import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const settings = JSON.parse(
	readFileSync(new URL('../project.inlang/settings.json', import.meta.url), 'utf8')
);
const load = (locale) =>
	JSON.parse(readFileSync(new URL(`../messages/${locale}.json`, import.meta.url), 'utf8'));
const placeholders = (text) =>
	[...String(text).matchAll(/\{([A-Za-z0-9_]+)\}/g)].map((m) => m[1]).sort();

test('every locale has every message of the base locale, with the same placeholders and no empty text', () => {
	const base = load(settings.baseLocale);
	for (const locale of settings.locales.filter((name) => name !== settings.baseLocale)) {
		const other = load(locale);
		const missing = Object.keys(base).filter((key) => !(key in other));
		const extra = Object.keys(other).filter((key) => !(key in base));
		assert.deepEqual(missing, [], `${locale} misses keys`);
		assert.deepEqual(extra, [], `${locale} has keys the base locale lacks`);
		for (const key of Object.keys(base)) {
			if (key.startsWith('$')) continue;
			assert.notEqual(String(other[key]).trim(), '', `${locale}.${key} is empty`);
			assert.deepEqual(
				placeholders(other[key]),
				placeholders(base[key]),
				`${locale}.${key} placeholders`
			);
		}
	}
});
