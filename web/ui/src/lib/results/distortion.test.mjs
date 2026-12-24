import { test } from 'node:test';
import assert from 'node:assert/strict';
import { distortionWarnings } from './distortion.ts';

test('keeps report warnings and leaves the advice ones to the advice block', () => {
	const kept = { code: 'CONCENTRATION', severity: 'medium', message: 'top 3' };
	assert.deepEqual(distortionWarnings([kept, { code: 'ADVICE_NOT_APPLIED', message: 'x' }, {}]), [
		kept
	]);
	assert.deepEqual(distortionWarnings(undefined), []);
});
