import assert from 'node:assert/strict';
import test from 'node:test';
import { findFolder } from './strategy_tree.ts';

test('a folder is found by its whole name', () => {
	assert.equal(findFolder(['MyTrend/', 'a/Trend/'], 'Trend'), 'a/Trend/');
	assert.equal(findFolder(['a/Trend/', 'Trend/'], 'Trend'), 'Trend/');
	assert.equal(findFolder(['MyTrend/'], 'Trend'), undefined);
});
