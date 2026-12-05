import assert from 'node:assert/strict';
import test from 'node:test';
import { describeLifecycleRun } from './lifecycle.ts';

test('a previous run without a stop timestamp preserves its last observed event', () => {
  const startup = { at_ms: 10, kind: 'startup', result: 'started' };
  const stopRequested = { at_ms: 20, kind: 'stop_requested', result: 'started' };
  const finality = { at_ms: 20, kind: 'order_finality', result: 'unconfirmed' };
  const run = { started_ms: 10, events: [stopRequested, finality, startup] };

  const { status, events } = describeLifecycleRun(run, true);
  assert.equal(status, 'interrupted');
  assert.deepEqual(events, [startup, stopRequested, finality]);
  assert.equal(events.at(-1), finality);
  assert.deepEqual(run.events, [stopRequested, finality, startup]);
});

test('an open current run has an unknown stop time and a recorded stop applies to either run', () => {
  const run = { started_ms: 10, events: [] };
  assert.equal(describeLifecycleRun(run, false).status, 'unknown');
  for (const previous of [false, true]) {
    assert.equal(describeLifecycleRun({ ...run, stopped_ms: 20 }, previous).status, 'stopped');
  }
});
