import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const page = readFileSync(new URL('../../routes/dash/log/+page.svelte', import.meta.url), 'utf8');

// .bb-log caps a block at 24rem and scrolls itself. On the log page the outer region is the scroller
// (auto-scroll, load older): an inner cap left half the page empty and showed the oldest lines.
test('the log page block has no height cap of its own', () => {
	assert.match(page, /class="bb-log[^"]*"\s+style="--bb-log-max-h: none"/);
});
