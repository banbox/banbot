import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

// A refusal raised from a dialog or drawer must not be hidden behind it.
test('toasts stack above drawers and daisyUI modals', () => {
	const read = (path) => readFileSync(new URL(path, import.meta.url), 'utf8');
	const toast = Number(read('../src/style.css').match(/--bb-z-toast:\s*(\d+)/)[1]);
	const modal = Number(
		read('../node_modules/daisyui/components/modal.css').match(/z-index:(\d+)/)[1]
	);
	const drawer = Number(
		read('../src/lib/dev/DrawerDataTools.svelte').match(/drawer-side z-\[(\d+)\]/)[1]
	);
	assert.ok(toast > modal, `toast ${toast} <= modal ${modal}`);
	assert.ok(toast > drawer, `toast ${toast} <= drawer ${drawer}`);
});
