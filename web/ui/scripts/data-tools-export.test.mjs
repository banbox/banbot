import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

// The editor reports changes debounced: Execute must flush it or it submits the previous config.
test('data export submits the config shown in the editor', () => {
	const source = readFileSync(
		new URL('../src/lib/dev/DrawerDataTools.svelte', import.meta.url),
		'utf8'
	);
	assert.match(source, /editor\?\.flushChanges\(\);\s*params\.config = form\.yamlConfig;/);
});
