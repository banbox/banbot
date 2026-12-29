import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

// Market orders have no limit price: the detail summary must show the filled average, not 0.
test('order detail summarises entry and exit at the filled price', () => {
	const detail = readFileSync(new URL('./InOutOrderDetail.svelte', import.meta.url), 'utf8');
	for (const leg of ['enter', 'exit']) {
		assert.ok(
			detail.includes(`fmtAmount(currentOrder.${leg}?.average || currentOrder.${leg}?.price)`)
		);
	}
});
