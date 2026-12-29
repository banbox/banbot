import assert from 'node:assert/strict';
import test from 'node:test';
import { worksDuringSetup } from './setup-pages.ts';

test('only the configuration and connection pages work during setup', () => {
	for (const path of ['/', '/setting', '/setting/', '/ai'])
		assert.equal(worksDuringSetup(path), true, path);
	for (const path of ['/data', '/tasks', '/strategy', '/backtest/new', '/kline', '/agent'])
		assert.equal(worksDuringSetup(path), false, path);
});
