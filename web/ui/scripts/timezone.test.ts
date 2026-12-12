import assert from 'node:assert/strict';
import { test } from 'node:test';
import { registerHooks } from 'node:module';

// The app modules use extensionless relative imports (resolved by Vite); give node the same resolution.
registerHooks({
	resolve(specifier, context, nextResolve) {
		// klinecharts' CJS entry is a UMD bundle without named exports under node; use its ESM build.
		if (specifier === 'klinecharts') {
			return nextResolve(
				new URL('../node_modules/klinecharts/dist/index.esm.js', import.meta.url).href,
				context
			);
		}
		if (/^\.\.?\//.test(specifier) && !/\.[cm]?[jt]s$/.test(specifier)) {
			try {
				return nextResolve(specifier + '.ts', context);
			} catch {
				// fall through to the default resolution
			}
		}
		try {
			return nextResolve(specifier, context);
		} catch (err) {
			// dayjs plugins are imported without extension (CJS packages without an exports map)
			if (specifier.startsWith('dayjs/plugin/')) return nextResolve(specifier + '.js', context);
			throw err;
		}
	}
});

const { FormatDateType } = await import('klinecharts');
const {
	adjustFromTo,
	fmtDateStr,
	formatInstant,
	formatLogTimes,
	makeFormatDate,
	parseInputTime,
	parseServerUTC
} = await import('../src/lib/dateutil.ts');
const { BROWSER_TIMEZONE, curTZ, initTimezone, setTimezone, TIMEZONE_STORAGE_KEY } =
	await import('../src/lib/stores/timezone.ts');

test('browser preference loads, persists, follows other tabs and falls back for invalid data', () => {
	const localZone = Intl.DateTimeFormat().resolvedOptions().timeZone;
	assert.equal(curTZ(), localZone);
	let stored = 'Asia/Tokyo';
	let storageChanged: ((event: { key: string; newValue: string }) => void) | undefined;
	const browser = {
		localStorage: {
			getItem: (key: string) => {
				assert.equal(key, TIMEZONE_STORAGE_KEY);
				return stored;
			},
			setItem: (key: string, value: string) => {
				assert.equal(key, TIMEZONE_STORAGE_KEY);
				stored = value;
			}
		},
		addEventListener: (type: string, listener: typeof storageChanged) => {
			assert.equal(type, 'storage');
			storageChanged = listener;
		}
	};
	Object.defineProperty(globalThis, 'window', { value: browser, configurable: true });
	try {
		initTimezone();
		assert.equal(curTZ(), 'Asia/Tokyo');
		setTimezone('America/Toronto');
		assert.equal(stored, 'America/Toronto');
		assert.equal(curTZ(), 'America/Toronto');
		assert.equal(parseInputTime('2026-01-01T00:00'), Date.parse('2026-01-01T05:00:00Z'));

		storageChanged?.({ key: TIMEZONE_STORAGE_KEY, newValue: 'Invalid/Timezone' });
		assert.equal(curTZ(), localZone);
		setTimezone(BROWSER_TIMEZONE);
		assert.equal(stored, BROWSER_TIMEZONE);
	} finally {
		Reflect.deleteProperty(globalThis, 'window');
	}
});

test('wall times use the selected timezone and reject DST gaps and overlaps', () => {
	const zone = 'America/New_York';
	assert.equal(parseInputTime('2026-03-08T01:59', zone), Date.parse('2026-03-08T06:59:00Z'));
	assert.equal(parseInputTime('2026-03-08T03:00', zone), Date.parse('2026-03-08T07:00:00Z'));
	assert.ok(Number.isNaN(parseInputTime('2026-03-08T02:30', zone)));
	assert.ok(Number.isNaN(parseInputTime('2026-11-01T01:30', zone)));
	assert.ok(Number.isNaN(parseInputTime('2026-02-30T01:30', zone)));
	assert.equal(parseInputTime('20260308', zone), Date.parse('2026-03-08T05:00:00Z'));
	assert.equal(
		parseInputTime('2026-03-08T23:59:59.999', zone),
		Date.parse('2026-03-09T03:59:59.999Z')
	);
	assert.ok(Number.isNaN(parseInputTime('2026-10-04T02:15', 'Australia/Lord_Howe')));
	assert.ok(Number.isNaN(parseInputTime('2026-04-05T01:45', 'Australia/Lord_Howe')));
	assert.equal(parseInputTime('', zone), 0);
});

test('Unix values and explicit offsets preserve the instant', () => {
	const zone = 'Australia/Sydney';
	const early = Date.parse('2026-11-01T05:30:00Z');
	const late = Date.parse('2026-11-01T06:30:00Z');
	assert.equal(parseInputTime('2026-11-01T01:30:00-04:00', zone), early);
	assert.equal(parseInputTime('2026-11-01T01:30:00-05:00', zone), late);
	assert.equal(parseInputTime(String(early), zone), early);
	assert.equal(parseInputTime(String(late / 1000), zone), late);
	assert.equal(fmtDateStr(early, 'HH:mm Z', 'America/New_York'), '01:30 -04:00');
	assert.equal(fmtDateStr(late / 1000, 'HH:mm ZZ', 'America/New_York'), '01:30 -0500');
	assert.equal(formatInstant(early, 'YYYY-MM-DDTHH:mm', 'Asia/Kathmandu'), '2026-11-01T11:15');
	assert.equal(formatInstant(Date.parse('2026-03-08T02:30:00Z'), 'HH:mm', 'UTC'), '02:30');
});

test('chart labels use the selected zone while automatic ranges align to UTC', () => {
	const stamp = Date.parse('2026-03-08T07:00:00Z');
	const chartTime = makeFormatDate('minute', 'America/New_York');
	assert.equal(chartTime(stamp - 60000, '', FormatDateType.XAxis), '01:59');
	assert.equal(chartTime(stamp, '', FormatDateType.Crosshair), '2026-03-08 03:00');
	assert.deepEqual(
		adjustFromTo({ timespan: 'week', multiplier: 1, timeframe: '1w', secs: 604800 }, stamp, 1),
		[Date.parse('2026-02-23T00:00:00Z'), Date.parse('2026-03-02T00:00:00Z')]
	);
	assert.deepEqual(
		adjustFromTo({ timespan: 'month', multiplier: 1, timeframe: '1M', secs: 2592000 }, stamp, 1),
		[Date.parse('2026-02-01T00:00:00Z'), Date.parse('2026-03-01T00:00:00Z')]
	);
});

test('legacy Go logs use UTC and offset-bearing logs use their encoded instant', () => {
	const legacy = '2026/11/29 12:18:45.689';
	const current = '2026/11/29 18:03:45.689 +05:45';
	assert.equal(parseServerUTC(legacy), Date.parse('2026-11-29T12:18:45.689Z'));
	assert.equal(
		formatLogTimes(`${legacy} INFO old\r\n${current} INFO new\n\tat trace\n`, 'America/New_York'),
		'2026/11/29 07:18:45.689 -05:00 INFO old\r\n2026/11/29 07:18:45.689 -05:00 INFO new\n\tat trace\n'
	);
});
