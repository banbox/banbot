import assert from 'node:assert/strict';
import test from 'node:test';
import { filterLogs, logTopic } from './log-topic.ts';

test('status topics select matching lines and can be cleared', () => {
  const lines = [
    'time-series robot stopping',
    'ohlcv interval too big, may lost data',
    'hub operation failed',
    'embedded pending tick recovered',
    'strategy scan complete'
  ];
  const logs = lines.join('\n');
  for (const [index, topic] of ['process', 'market', 'connection', 'reconciliation'].entries()) {
    assert.equal(filterLogs(logs, logTopic(topic)), lines[index]);
  }
  for (const value of [null, 'anything', '__proto__']) {
    assert.equal(filterLogs(logs, logTopic(value)), logs);
  }
});
