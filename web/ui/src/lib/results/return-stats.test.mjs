import assert from 'node:assert/strict';
import test from 'node:test';
import { benchmarkExcess, savedReturnStats } from './return-stats.ts';

const day = 86_400_000;
const series = (...values) => values.map((value, index) => [index * day, value]);
const near = (actual, expected) =>
	assert.ok(Math.abs(actual - expected) < 1e-10, `${actual} != ${expected}`);

test('saved daily returns use simple returns and sample volatility', () => {
	const stats = savedReturnStats(series(100, 110, 99, 99));
	assert.equal(stats.status, 'ready');
	near(stats.total, -1);
	assert.equal(stats.count, 3);
	near(stats.mean, 0);
	near(stats.volatility, 10);
	near(stats.positive, 100 / 3);
});

test('missing, insufficient and malformed reports have separate statuses', () => {
	for (const value of [null, undefined]) assert.equal(savedReturnStats(value).status, 'old');
	for (const value of [[], series(100), series(0, 0)])
		assert.equal(savedReturnStats(value).status, 'empty');
	for (const value of [
		series(100, null),
		series(100, -1),
		series(100, Infinity),
		[
			[0, 100],
			[0, 110]
		]
	]) {
		assert.equal(savedReturnStats(value).status, 'invalid');
	}
});

test('gaps are excluded and liquidation counts once as a loss', () => {
	const stats = savedReturnStats([
		[0, 100],
		[2 * day, 120],
		[3 * day, 0],
		[4 * day, 0]
	]);
	assert.equal(stats.total, -100);
	assert.equal(stats.count, 1);
	assert.equal(stats.mean, -100);
	assert.equal(stats.volatility, null);
	assert.equal(stats.positive, 0);
	assert.deepEqual(stats.histogram, [{ min: -100, max: -100, count: 1 }]);
	const onlyGap = savedReturnStats([
		[0, 100],
		[2 * day, 125]
	]);
	assert.equal(onlyGap.total, 25);
	assert.equal(onlyGap.count, 0);
	assert.equal(onlyGap.mean, null);
	assert.deepEqual(onlyGap.histogram, []);
});

test('monthly return compounds daily moves and assigns midnight closes to the previous UTC day', () => {
	const start = Date.UTC(2025, 0, 30);
	const stats = savedReturnStats(
		series(100, 110, 121, 108.9).map(([time, value]) => [start + time, value])
	);
	assert.deepEqual(
		stats.monthly.map((row) => row.month),
		['2025-01', '2025-02']
	);
	near(stats.monthly[0].value, 21);
	near(stats.monthly[1].value, -10);
	assert.deepEqual(
		savedReturnStats([
			[start - 4 * day, 100],
			[start - 3 * day, 110],
			[start, 120],
			[start + day, 140]
		]).monthly,
		[]
	);
});

test('rolling Sharpe requires a contiguous 30-day window with nonzero sample volatility', () => {
	const values = Array.from({ length: 32 }, (_, i) => (i % 2 ? 110 : 100));
	const stats = savedReturnStats(series(...values));
	assert.equal(stats.rolling.length, 1);
	const [first, second] = stats.rolling[0];
	assert.equal(first[0], 30 * day);
	assert.equal(second[0], 31 * day);
	const negative = (100 / 110 - 1) * 100;
	const mean = (10 + negative) / 2;
	const deviation = (Math.sqrt(30 / 29) * (10 - negative)) / 2;
	near(first[1], (mean / deviation) * Math.sqrt(365));
	assert.deepEqual(savedReturnStats(series(...values).filter((_, i) => i !== 15)).rolling, []);
	assert.deepEqual(savedReturnStats(series(...Array(32).fill(100))).rolling, []);
});

test('the histogram includes both extremes and counts every defined daily return once', () => {
	const stats = savedReturnStats(series(100, 110, 99, 99, 99));
	assert.equal(stats.histogram.length, 2);
	near(stats.histogram[0].min, -10);
	near(stats.histogram[1].max, 10);
	assert.equal(stats.histogram[0].max, stats.histogram[1].min);
	assert.equal(
		stats.histogram.reduce((total, bin) => total + bin.count, 0),
		stats.count
	);
});

test('excess rebases both returns at the first exact shared close inside bounds', () => {
	const equity = series(100, 120, 132, 144, 200);
	const benchmark = [
		[0, 0],
		[day, 20],
		[2 * day + 1, 25],
		[3 * day, 32],
		[4 * day, 65]
	];
	const result = benchmarkExcess(equity, benchmark, [day, 4 * day - 1]);
	assert.equal(result.start, day);
	assert.equal(result.end, 3 * day);
	near(result.strategyReturn, 20);
	near(result.benchmarkReturn, 10);
	near(result.excess, 10);
	assert.equal(result.activeCount, 0);
	assert.equal(result.trackingError, null);
	assert.equal(result.informationRatio, null);
});

test('excess requires two exact closes and a positive base, and allows a wipeout at the end', () => {
	const equity = series(100, 0, 0);
	assert.equal(
		benchmarkExcess(equity, [
			[1, 0],
			[day, 10]
		]),
		null
	);
	assert.equal(
		benchmarkExcess(equity, [
			[day, 0],
			[2 * day, 5]
		]),
		null
	);
	assert.equal(
		benchmarkExcess(equity, [
			[0, 0],
			[day, -100]
		]),
		null
	);
	assert.equal(benchmarkExcess(equity, series(0, 0)).excess, -100);
});

test('tracking error and information ratio use paired daily active returns and sample volatility', () => {
	const result = benchmarkExcess(series(100, 120, 132, 132, 200), [
		[0, 0],
		[day, 15],
		[2 * day, 15],
		[4 * day, 30]
	]);
	assert.equal(result.activeCount, 2);
	near(result.trackingError, Math.sqrt(12.5 * 365));
	near(result.informationRatio, 7.5 * Math.sqrt(365 / 12.5));
	const constant = benchmarkExcess(series(100, 100, 100), series(0, 0, 0));
	assert.equal(constant.trackingError, 0);
	assert.equal(constant.informationRatio, null);
});
