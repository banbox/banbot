import assert from 'node:assert/strict';
import test from 'node:test';
import { dashboardReceiver } from './events-protocol.ts';

const topics = ['orders', 'balance'];

test('filters topics and drops duplicate or out-of-order change frames', () => {
  const receive = dashboardReceiver(topics);
  assert.deepEqual(receive({ topics, snapshot: true }), topics);
  assert.deepEqual(receive({ topics: ['orders', 'jobs'], seq: 1 }), ['orders']);
  assert.deepEqual(receive({ topics: ['balance'], seq: 1 }), []);
  assert.deepEqual(receive({ topics: [] }), []);
  assert.deepEqual(receive({ topics: ['balance'], seq: 2 }), ['balance']);
  assert.deepEqual(receive({ topics: ['orders'], seq: 1 }), []);
  assert.equal(receive({ topics, seq: '3' }), undefined);
  assert.deepEqual(receive({ topics: ['orders'], seq: 3 }), ['orders']);
});

test('refreshes all subscribed queries after a gap or a reconnect', () => {
  const receive = dashboardReceiver(topics);
  receive({ topics, snapshot: true });
  assert.deepEqual(receive({ topics: ['orders'], seq: 2 }), topics);
  assert.deepEqual(receive({ topics: ['balance'], seq: 3 }), ['balance']);

  const reconnect = dashboardReceiver(topics);
  assert.deepEqual(reconnect({ topics, snapshot: true }), topics);
  assert.deepEqual(reconnect({ topics: ['balance'], seq: 1 }), ['balance']);
  assert.deepEqual(dashboardReceiver(topics)({ topics: ['orders'] }), topics);
});

test('an immediate order subscription can use another topic for periodic refresh', () => {
  const receive = dashboardReceiver(topics, ['orders']);
  assert.deepEqual(receive({ topics, snapshot: true }), topics);
  assert.deepEqual(receive({ topics: ['orders'] }), []);
  assert.deepEqual(receive({ topics: ['orders'], seq: 1 }), ['orders']);
  assert.deepEqual(receive({ topics }), ['balance']);
});

test('lifecycle changes refresh only the lifecycle subscription', () => {
  const receiveLifecycle = dashboardReceiver(['lifecycle']);
  const receiveBoard = dashboardReceiver(['execution', 'orders', 'balance'], ['orders']);
  assert.deepEqual(receiveLifecycle({ topics: ['lifecycle'], snapshot: true }), ['lifecycle']);
  receiveBoard({ topics: ['execution', 'orders', 'balance'], snapshot: true });
  const change = { topics: ['lifecycle'], seq: 1 };
  assert.deepEqual(receiveLifecycle(change), ['lifecycle']);
  assert.deepEqual(receiveBoard(change), []);
});
