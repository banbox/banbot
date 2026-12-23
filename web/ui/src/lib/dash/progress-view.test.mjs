import assert from 'node:assert/strict';
import test from 'node:test';
import { progressView } from './progress-view.ts';

test('strategy progress shows a skeleton only while the first request is pending', () => {
	assert.equal(progressView(null, false), 'loading');
	assert.equal(progressView(null, true), 'error');
	assert.equal(progressView({ strategy_jobs: [] }, false), 'empty');
	assert.equal(progressView({}, false), 'empty');
	assert.equal(progressView({ strategy_jobs: [{}] }, false), 'list');
});
