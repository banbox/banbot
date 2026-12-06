import assert from 'node:assert/strict';
import test from 'node:test';
import {
  axisTemplate, buildEquityCurve, curvePrefsKey, equityChange, equityScale, parseCurvePrefs, pnlRangeStart, refreshWait, resolveKind,
} from './pnl-curve.ts';

test('range start is open for all and a fixed number of days back otherwise', () => {
  assert.equal(pnlRangeStart('all', 1_000_000_000), 0);
  assert.equal(pnlRangeStart('7', 10 * 86_400_000), 3 * 86_400_000);
});

test('equity response is sorted, invalid points dropped, bot-only fields kept', () => {
  const curve = buildEquityCurve({
    currency: 'USDT', available: { bot: true, exchange: false },
    points: [{ t: 3, v: 10, pnl: 1, open: 2 }, { t: 1, v: 9 }, { t: 2, v: null }, { t: 'x', v: 1 }, { t: 4 }],
  });
  assert.deepEqual(curve.points, [{ t: 1, v: 9 }, { t: 3, v: 10, pnl: 1, open: 2 }]);
  assert.equal(curve.currency, 'USDT');
  assert.deepEqual(curve.available, { bot: true, exchange: false });
  assert.deepEqual(buildEquityCurve(undefined).points, []);
  assert.deepEqual(buildEquityCurve({ points: 5 }).points, []);
});

test('stored preferences fall back to bot and 30 days when invalid', () => {
  assert.deepEqual(parseCurvePrefs('{"kind":"exchange","range":"90"}'), { kind: 'exchange', range: '90' });
  assert.deepEqual(parseCurvePrefs('{"kind":"x","range":"1"}'), { kind: 'bot', range: '30' });
  assert.deepEqual(parseCurvePrefs('not json'), { kind: 'bot', range: '30' });
  assert.deepEqual(parseCurvePrefs(null), { kind: 'bot', range: '30' });
  assert.equal(curvePrefsKey('abc'), 'banbot-dash-curve:abc');
});

test('an unavailable selection falls back to the other available source', () => {
  assert.equal(resolveKind('exchange', { bot: true, exchange: false }), 'bot');
  assert.equal(resolveKind('bot', { bot: false, exchange: true }), 'exchange');
  assert.equal(resolveKind('exchange', { bot: true, exchange: true }), 'exchange');
  assert.equal(resolveKind('exchange', {}), 'exchange');
  assert.equal(resolveKind('bot', { bot: false, exchange: false }), 'bot');
});

test('change is measured against the range start', () => {
  const up = equityChange(10000, 10123.4);
  assert.ok(Math.abs(up.delta - 123.4) < 1e-9 && Math.abs(up.ratio - 0.01234) < 1e-12);
  assert.equal(up.trend, 'up');
  assert.equal(equityChange(100, 90).trend, 'down');
  assert.equal(equityChange(100, 100).trend, 'flat');
  assert.equal(equityChange(0, 5).ratio, null);
});

test('axis labels show time only for spans up to two days', () => {
  assert.equal(axisTemplate(2 * 86_400_000), 'MM-DD HH:mm');
  assert.equal(axisTemplate(2 * 86_400_000 + 1), 'YYYY-MM-DD');
});

test('scale adapts to the data, leaves margin and does not force zero', () => {
  const scale = equityScale([10000, 10200, 10100]);
  assert.ok(scale.min > 9000 && scale.min < 10000);
  assert.ok(scale.max > 10200 && scale.max < 11000);
  assert.ok(scale.ticks.length >= 3 && scale.ticks.length <= 8);
  assert.ok(!scale.ticks.includes(0));
  const flat = equityScale([500, 500]);
  assert.ok(flat.min < 500 && flat.max > 500);
  const small = equityScale([1.001, 1.004]);
  assert.ok(small.decimals >= 3);
  assert.deepEqual(equityScale([]).ticks, [0, 1]);
});

test('refresh is throttled to one request per gap', () => {
  assert.equal(refreshWait(0, 1000), 0);
  assert.equal(refreshWait(1000, 11_000), 20_000);
  assert.equal(refreshWait(1000, 31_000), 0);
  assert.equal(refreshWait(1000, 90_000), 0);
});
