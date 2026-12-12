import assert from 'node:assert/strict';
import { test } from 'node:test';
import { artifactTitle, changedFields, evaluationMetrics, nextOffset } from './workbench.ts';

test('factor draft patch sends only changed supported fields, preserving string zeros and clear intent', () => {
	const original = {
		definition: 'OldFactor',
		'portfolio.k': '3',
		'portfolio.short_notional': '0.5',
		'portfolio.builder': 'top-bottom',
		'portfolio.custom': 'keep'
	};
	assert.deepEqual(changedFields(original, { ...original }), {});
	assert.deepEqual(
		changedFields(original, {
			...original,
			definition: '',
			expressions: 'timeframe: 1h\noutputs: {}\n',
			'portfolio.k': '0',
			'portfolio.short_notional': ' ',
			'portfolio.custom': 'ignore'
		}),
		{
			definition: null,
			expressions: 'timeframe: 1h\noutputs: {}\n',
			'portfolio.k': '0',
			'portfolio.short_notional': null
		}
	);
});

test('evaluation extracts capitalized report labels, valid zero and missing metrics', () => {
	const metric = (Value, Validity = 'valid') => ({ Value, Validity });
	const row = {
		Kind: 'evaluation',
		Report: {
			DecisionTime: 1000,
			Columns: {
				momentum: {
					Labels: {
						'return-1h': {
							IC: metric(0),
							RankIC: metric(null, 'missing'),
							QuintileReturns: [
								metric(-0.1),
								metric(0),
								metric(null, 'warmup'),
								metric(0.1),
								metric(0.2)
							]
						}
					}
				}
			}
		}
	};
	assert.deepEqual(evaluationMetrics(row), [
		{
			column: 'momentum',
			label: 'return-1h',
			ic: 0,
			rankIC: null,
			quintiles: [-0.1, 0, null, 0.1, 0.2]
		}
	]);
	assert.equal(artifactTitle(row), 'evaluation · 1970-01-01T00:00:01.000Z');
	assert.equal(
		artifactTitle({ Kind: 'allocation-decision', DecisionTime: 9e16 }),
		'allocation-decision'
	);
	assert.deepEqual(evaluationMetrics({ Kind: 'decision' }), []);
});

test('artifact pagination only accepts a forward, safe integer offset', () => {
	assert.equal(nextOffset(0, { rows: [], next: 50 }), 50);
	for (const next of [undefined, null, 0, 50, 50.5, Infinity, '100']) {
		assert.equal(nextOffset(50, { rows: [], next }), undefined);
	}
});
