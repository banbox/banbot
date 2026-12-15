import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import {
	annualReturnView,
	benchmarkExcess,
	periodsPerYear,
	savedReturnStats,
	sharpeByReturns
} from './return-stats.ts';

const day = 86_400_000;
/** Observation-day return rows (UTC day end ms, fraction) from fractions, one per day from day 1. */
const returnRows = (...values) => values.map((value, index) => [(index + 1) * day, value]);
const series = (...values) => values.map((value, index) => [index * day, value]);
const near = (actual, expected, tolerance = 1e-10) =>
	assert.ok(
		Math.abs(actual - expected) <= tolerance * Math.max(1, Math.abs(expected)),
		`${actual} != ${expected}`
	);

test('saved daily returns use simple returns and sample volatility', () => {
	const stats = savedReturnStats(returnRows(0.1, -0.1, 0), 365);
	assert.equal(stats.status, 'ready');
	near(stats.total, (1.1 * 0.9 - 1) * 100);
	assert.equal(stats.count, 3);
	near(stats.mean, 0);
	near(stats.volatility, 10);
	near(stats.positive, 100 / 3);
});

test('missing, empty and malformed reports have separate statuses', () => {
	for (const value of [null, undefined]) assert.equal(savedReturnStats(value, 365).status, 'old');
	assert.equal(savedReturnStats([], 365).status, 'empty');
	for (const value of [
		returnRows(null),
		returnRows(-1.5),
		returnRows(Infinity),
		[
			[0, 0.1],
			[0, 0.2]
		]
	]) {
		assert.equal(savedReturnStats(value, 365).status, 'invalid');
	}
});

test('a liquidation counts once as a -100% day and observation rows are not required to be adjacent days', () => {
	const stats = savedReturnStats(
		[
			[day, 0.2],
			[4 * day, -1],
			[5 * day, 0]
		],
		242
	);
	assert.equal(stats.status, 'ready');
	assert.equal(stats.total, -100);
	assert.equal(stats.count, 3);
	// a weekend between two observation days is no gap: both returns count
	const weekend = savedReturnStats(
		[
			[5 * day, 0.01],
			[8 * day, 0.02]
		],
		242
	);
	assert.equal(weekend.count, 2);
	assert.deepEqual(savedReturnStats(returnRows(0.25), 365).histogram, [
		{ min: 25, max: 25, count: 1 }
	]);
});

test('monthly return compounds daily moves and assigns midnight closes to the previous UTC day', () => {
	const start = Date.UTC(2025, 0, 30);
	const stats = savedReturnStats(
		[
			[start + day, 0.1],
			[start + 2 * day, 0.1],
			[start + 3 * day, -0.1]
		],
		365
	);
	assert.deepEqual(
		stats.monthly.map((row) => row.month),
		['2025-01', '2025-02']
	);
	near(stats.monthly[0].value, 21);
	near(stats.monthly[1].value, -10);
});

test('rolling Sharpe is the report Sharpe of every 30 consecutive observation-day returns', () => {
	const values = Array.from({ length: 32 }, (_, i) => (i % 2 ? 0.1 : -0.05));
	const stats = savedReturnStats(returnRows(...values), 365);
	assert.equal(stats.rolling.length, 3);
	assert.equal(stats.rolling[0][0], 30 * day);
	assert.equal(stats.rolling[2][0], 32 * day);
	// population deviation (metrics.CalcMeasures), annualised with sqrt(periodsPerYear)
	const mean = (0.1 - 0.05) / 2;
	const deviation = (0.1 + 0.05) / 2;
	near(stats.rolling[0][1], (mean / deviation) * Math.sqrt(365));
	// 242.4 days a year annualise with sqrt(242), not sqrt(365)
	near(
		savedReturnStats(returnRows(...values), 242.4).rolling[0][1],
		(mean / deviation) * Math.sqrt(242)
	);
	// no usable annualDays: no annualised figure instead of a 365 assumption
	assert.deepEqual(savedReturnStats(returnRows(...values), undefined).rolling, []);
	assert.deepEqual(savedReturnStats(returnRows(...values), 0).rolling, []);
	// a flat window has Sharpe 0 like the backend
	assert.equal(savedReturnStats(returnRows(...Array(30).fill(0)), 365).rolling[0][1], 0);
});

test('periodsPerYear is metrics.FactorPeriods', () => {
	assert.equal(periodsPerYear(365), 365);
	assert.equal(periodsPerYear(242.4), 242);
	assert.equal(periodsPerYear(242.5), 243);
	assert.equal(periodsPerYear(0.2), 1);
	for (const bad of [0, -1, NaN, Infinity, null, undefined])
		assert.equal(periodsPerYear(bad), null);
});

test('the histogram includes both extremes and counts every defined daily return once', () => {
	const stats = savedReturnStats(returnRows(0.1, -0.1, 0, 0), 365);
	assert.equal(stats.histogram.length, 2);
	near(stats.histogram[0].min, -10);
	near(stats.histogram[1].max, 10);
	assert.equal(stats.histogram[0].max, stats.histogram[1].min);
	assert.equal(
		stats.histogram.reduce((total, bin) => total + bin.count, 0),
		stats.count
	);
});

test('annual return is shown as the backend reported it', () => {
	assert.deepEqual(annualReturnView(undefined), { status: 'old' });
	assert.deepEqual(annualReturnView({}), { status: 'old' });
	assert.deepEqual(annualReturnView({ annualReturnPct: 12.5, annualReturnDays: 90 }), {
		status: 'ready',
		pct: 12.5,
		days: 90
	});
	assert.deepEqual(
		annualReturnView({
			annualReturnPct: null,
			annualReturnDays: 20,
			annualReturnReason: 'too_short'
		}),
		{ status: 'unavailable', reason: 'too_short', days: 20 }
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
	const result = benchmarkExcess(equity, benchmark, 365, [day, 4 * day - 1]);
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
		benchmarkExcess(
			equity,
			[
				[1, 0],
				[day, 10]
			],
			365
		),
		null
	);
	assert.equal(
		benchmarkExcess(
			equity,
			[
				[day, 0],
				[2 * day, 5]
			],
			365
		),
		null
	);
	assert.equal(
		benchmarkExcess(
			equity,
			[
				[0, 0],
				[day, -100]
			],
			365
		),
		null
	);
	assert.equal(benchmarkExcess(equity, series(0, 0), 365).excess, -100);
});

test('tracking error and information ratio use paired active returns on the report convention', () => {
	const equity = series(100, 120, 132, 132, 200);
	const benchmark = [
		[0, 0],
		[day, 15],
		[2 * day, 15],
		[4 * day, 30]
	];
	const result = benchmarkExcess(equity, benchmark, 365);
	assert.equal(result.activeCount, 2);
	// active returns 5 and 10 percentage points: mean 7.5, population deviation 2.5
	near(result.trackingError, 2.5 * Math.sqrt(365));
	near(result.informationRatio, 3 * Math.sqrt(365));
	// the same data annualised for a 252-day market
	near(benchmarkExcess(equity, benchmark, 252).informationRatio, 3 * Math.sqrt(252));
	// without a usable annualDays there is no annualised figure
	assert.equal(benchmarkExcess(equity, benchmark, undefined).trackingError, null);
	assert.equal(benchmarkExcess(equity, benchmark, undefined).informationRatio, null);
	const constant = benchmarkExcess(series(100, 100, 100), series(0, 0, 0), 365);
	assert.equal(constant.trackingError, 0);
	assert.equal(constant.informationRatio, 0);
});

test('active returns pair adjacent observations of a calendar market (no weekend gap)', () => {
	// observation days 1, 2, 5 (a weekend between 2 and 5): three observations, two active returns
	const equity = [
		[day, 100],
		[2 * day, 110],
		[5 * day, 121]
	];
	const benchmark = [
		[day, 0],
		[2 * day, 5],
		[5 * day, 10.25]
	];
	assert.equal(benchmarkExcess(equity, benchmark, 242).activeCount, 2);
});

// ---- the shared fixture generated by the Go code (opt/metrics TestReturnMeasuresFixture) ----

const fixture = JSON.parse(
	readFileSync(
		new URL('../../../../../opt/metrics/testdata/return_measures.json', import.meta.url),
		'utf8'
	)
);

test('the shared fixture has the cases the UI relies on', () => {
	const names = fixture.cases.map((c) => c.name);
	for (const name of ['crypto_365', 'a_share_242', 'fractional_annual_days', 'too_short', 'empty'])
		assert.ok(names.includes(name), `fixture lacks ${name}`);
});

for (const c of fixture.cases) {
	test(`fixture ${c.name}: Sharpe, rolling Sharpe and active-return measures equal the Go values`, () => {
		const expectedSharpe = c.returns.length ? c.sharpe : null; // Go reports 0 for no returns, the UI none
		const sharpe = sharpeByReturns(c.returns, c.annualDays);
		if (expectedSharpe === null) assert.equal(sharpe, null);
		else near(sharpe, expectedSharpe, 1e-9);

		const stats = savedReturnStats(returnRows(...c.returns), c.annualDays);
		if (!c.returns.length) {
			assert.equal(stats.status, 'empty');
		} else {
			assert.equal(stats.rolling.length, c.rolling30.length);
			stats.rolling.forEach(([, value], i) => near(value, c.rolling30[i], 1e-9));
		}

		const annual = annualReturnView({
			annualReturnPct: c.annualReturn.pct,
			annualReturnDays: c.annualReturn.days,
			annualReturnReason: c.annualReturn.reason
		});
		if (c.annualReturn.pct === null) {
			assert.deepEqual(annual, {
				status: 'unavailable',
				reason: c.annualReturn.reason,
				days: c.annualReturn.days
			});
		} else {
			assert.deepEqual(annual, {
				status: 'ready',
				pct: c.annualReturn.pct,
				days: c.annualReturn.days
			});
		}

		if (!c.benchmark) return;
		let growth = 100;
		let base = 1;
		const equity = [[0, growth]];
		const points = [[0, 0]];
		c.returns.forEach((value, i) => {
			growth *= 1 + value;
			base *= 1 + c.benchmark[i];
			equity.push([(i + 1) * day, growth]);
			points.push([(i + 1) * day, (base - 1) * 100]);
		});
		const excess = benchmarkExcess(equity, points, c.annualDays);
		assert.equal(excess.activeCount, c.returns.length);
		near(excess.informationRatio, c.informationRatio, 1e-8);
		near(excess.trackingError, c.trackingError * 100, 1e-8);
	});
}
