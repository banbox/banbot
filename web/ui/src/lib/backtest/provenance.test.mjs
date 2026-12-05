import assert from 'node:assert/strict';
import test from 'node:test';
import { trialWindows } from './provenance.ts';

const trial = { start_ms: 100, end_ms: 200 };
const window = { train_start_ms: 100, train_end_ms: 200, test_end_ms: 250, status: 'ok' };

test('only a unique exact rolling record establishes the test range', () => {
  const neighbor = { ...window, train_end_ms: 210 };
  assert.deepEqual(trialWindows(trial, [neighbor, window]), {
    train: [100, 200], test: [200, 250], skipped: false
  });
  for (const records of [[], [neighbor], [window, window], [{ ...window, test_end_ms: 200 }]]) {
    assert.equal(trialWindows(trial, records).test, undefined);
  }
  assert.deepEqual(trialWindows(trial, []).train, [100, 200]);
});

test('a recorded skipped test retains its dates and invalid trial dates stay missing', () => {
  assert.deepEqual(trialWindows(trial, [{ ...window, status: 'skipped' }]), {
    train: [100, 200], test: [200, 250], skipped: true
  });
  assert.deepEqual(trialWindows({ ...trial, start_ms: 0 }, [window]), {});
  assert.deepEqual(trialWindows({ ...trial, end_ms: 9e15 }, [window]), {});
});
