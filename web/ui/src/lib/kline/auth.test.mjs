import assert from 'node:assert/strict';
import { test } from 'node:test';
import { chartToken, ohlcvSocketOptions } from './auth.ts';

test('chart bearer is confined to the selected live API', () => {
  const account = { url: 'https://robot.example', token: 'header.payload.signature' };
  assert.equal(chartToken(true, account.url, account), account.token);
  assert.equal(chartToken(false, account.url, account), '');
  assert.equal(chartToken(true, 'https://other.example', account), '');
  assert.equal(chartToken(true, '', account), '');
});

test('OHLCV uses the target scheme and keeps the bearer out of URLs', () => {
  const token = 'header.payload.signature';
  const live = ohlcvSocketOptions('https://robot.example/prefix/', 'http://localhost', token);
  assert.equal(live.url.href, 'wss://robot.example/prefix/api/ws/ohlcv');
  assert.deepEqual(live.protocols, ['banbot.ohlcv.v1', 'bearer.' + token]);
  const dev = ohlcvSocketOptions('', 'http://localhost:8000', '');
  assert.equal(dev.url.href, 'ws://localhost:8000/api/ws/ohlcv');
  assert.deepEqual(dev.protocols, []);
});
