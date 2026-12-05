import assert from 'node:assert/strict';
import { test } from 'node:test';
import { backtestDraftSearch, dataSearch, dataSelection, researchEvidence, researchTaskID, trialSearch } from './research.ts';

test('optimization draft links carry only a positive backtest task ID', () => {
  const params = new URLSearchParams(backtestDraftSearch(42));
  assert.deepEqual([...params], [['from_backtest', '42']]);
  assert.equal(researchTaskID(params.get('from_backtest')), 42);
  for (const invalid of [null, '', '0', '-1', '1e2', '42&token=secret', '9007199254740993']) {
    assert.equal(researchTaskID(invalid), null);
  }
});

test('existing trial and data links retain their source identity', () => {
  const selection = { sid: 42, exchange: 'binance', market: 'linear', timeframe: '5m',
    start_ms: 1704067200123, end_ms: 1704153600456 };
  assert.deepEqual(dataSelection(new URLSearchParams(dataSearch(selection))), selection);
  assert.deepEqual(Object.fromEntries(new URLSearchParams(trialSearch(47, 'abcdefghijkl'))),
    { optimization: '47', trial: 'abcdefghijkl' });
  assert.equal(researchEvidence({ market: 'linear', namespace: null, exchange: 'binance' }), 'linear · binance');
});
