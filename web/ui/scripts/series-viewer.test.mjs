import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const source = readFileSync(
	new URL('../src/lib/series/SeriesViewer.svelte', import.meta.url),
	'utf8'
);

test('a failed series query drops the previous table and columns', () => {
	const failed = source.slice(
		source.indexOf('if (rsp.code !== 200) {'),
		source.indexOf('queried = true;')
	);
	for (const reset of ['rows = [];', 'metadata = [];', "table = '';"]) {
		assert.ok(failed.includes(reset), `missing ${reset}`);
	}
});
