import assert from 'node:assert/strict';
import test from 'node:test';
import { findFolder, isUnder } from './strategy_tree.ts';

test('a folder is found by its whole name', () => {
	assert.equal(findFolder(['MyTrend/', 'a/Trend/'], 'Trend'), 'a/Trend/');
	assert.equal(findFolder(['a/Trend/', 'Trend/'], 'Trend'), 'Trend/');
	assert.equal(findFolder(['MyTrend/'], 'Trend'), undefined);
});

test('files below a removed folder count as removed', () => {
	assert.equal(isUnder('a/b.go', 'a/'), true);
	assert.equal(isUnder('ab/b.go', 'a/'), false);
	assert.equal(isUnder('a.go', 'a.go'), true);
	assert.equal(isUnder('a.go.bak', 'a.go'), false);
});
