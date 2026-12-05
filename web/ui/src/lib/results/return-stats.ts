import type { Point, TimeWindow } from './research';

const dayMS = 86_400_000;
const yearScale = Math.sqrt(365);
const sharpeDays = 30;

function summarize(values: number[]) {
  let mean = 0;
  let squaredDeviations = 0;
  let positive = 0;
  values.forEach((value, index) => {
    const delta = value - mean;
    mean += delta / (index + 1);
    squaredDeviations += delta * (value - mean);
    if (value > 0) positive++;
  });
  return {
    mean: values.length ? mean : null,
    deviation: values.length > 1 ? Math.sqrt(Math.max(0, squaredDeviations) / (values.length - 1)) : null,
    positive: values.length ? 100 * positive / values.length : null
  };
}

function validPoints(rows: Point[], minimum: number, inclusive: boolean): boolean {
  return Array.isArray(rows) && rows.every((row, index) =>
    Array.isArray(row) && row.length === 2 &&
    Number.isSafeInteger(row[0]) && Math.abs(row[0]) <= 8.64e15 &&
    Number.isFinite(row[1]) && (inclusive ? row[1] >= minimum : row[1] > minimum) &&
    (index === 0 || row[0] > rows[index - 1][0])
  );
}

export function savedReturnStats(equity: Point[] | null | undefined) {
  if (equity == null) return { status: 'old' } as const;
  if (!validPoints(equity, 0, true)) return { status: 'invalid' } as const;
  if (equity.length < 2 || equity[0][1] === 0) return { status: 'empty' } as const;

  const total = (equity[equity.length - 1][1] / equity[0][1] - 1) * 100;
  const daily: Point[] = [];
  for (let i = 1; i < equity.length; i++) {
    const [previousTime, previous] = equity[i - 1];
    const [time, current] = equity[i];
    if (time - previousTime !== dayMS || previous === 0) continue;
    const change = (current / previous - 1) * 100;
    if (!Number.isFinite(change)) return { status: 'invalid' } as const;
    daily.push([time, change]);
  }
  const values = daily.map(([, value]) => value);
  const { mean, deviation, positive } = summarize(values);
  if (!Number.isFinite(total) || (mean !== null && !Number.isFinite(mean)) ||
      (deviation !== null && !Number.isFinite(deviation))) return { status: 'invalid' } as const;
  return {
    status: 'ready', total, count: daily.length, mean, volatility: deviation, positive,
    monthly: monthlyReturns(daily), rolling: rollingSharpe(daily), histogram: histogram(values)
  } as const;
}

function monthlyReturns(daily: Point[]) {
  const months = new Map<string, { end: number; growth: number; valid: boolean }>();
  for (const [time, change] of daily) {
    // Midnight timestamps label the end of the preceding UTC day.
    const month = new Date(time - 1).toISOString().split('T')[0].slice(0, -3);
    const existing = months.get(month);
    months.set(month, {
      end: time,
      growth: (existing?.growth ?? 1) * (1 + change / 100),
      valid: !existing || (existing.valid && time - existing.end === dayMS)
    });
  }
  return [...months].flatMap(([month, { growth, valid }]) =>
    valid && Number.isFinite((growth - 1) * 100) ? [{ month, value: (growth - 1) * 100 }] : []
  );
}

function rollingSharpe(daily: Point[]): Point[][] {
  const segments: Point[][] = [];
  for (let i = sharpeDays - 1; i < daily.length; i++) {
    const time = daily[i][0];
    const start = i + 1 - sharpeDays;
    if (time - daily[start][0] !== (sharpeDays - 1) * dayMS) continue;
    const window = daily.slice(start, i + 1).map(([, value]) => value);
    const { mean, deviation } = summarize(window);
    if (mean === null || deviation === null || deviation === 0) continue;
    const ratio = mean / deviation * yearScale;
    if (!Number.isFinite(ratio)) continue;
    const previous = segments.at(-1);
    if (previous && time - previous.at(-1)![0] === dayMS) previous.push([time, ratio]);
    else segments.push([[time, ratio]]);
  }
  return segments;
}

function histogram(values: number[]) {
  if (!values.length) return [];
  let min = Infinity;
  let max = -Infinity;
  for (const value of values) {
    min = Math.min(min, value);
    max = Math.max(max, value);
  }
  if (min === max) return [{ min, max, count: values.length }];
  const count = Math.min(12, Math.ceil(Math.sqrt(values.length)));
  const width = (max - min) / count;
  const bins = Array.from({ length: count }, (_, i) => ({
    min: min + i * width,
    max: i === count - 1 ? max : min + (i + 1) * width,
    count: 0
  }));
  for (const value of values) bins[Math.min(count - 1, Math.floor((value - min) / width))].count++;
  return bins;
}

export function benchmarkExcess(equity: Point[], benchmark: Point[], bounds?: TimeWindow | null) {
  if (!validPoints(equity, 0, true) || !validPoints(benchmark, -100, false)) return null;

  type Match = { time: number; equity: number; benchmark: number };
  let first: Match | undefined;
  let last: Match | undefined;
  let benchmarkIndex = 0;
  const active: number[] = [];
  for (const [time, value] of equity) {
    if (bounds && time < bounds[0]) continue;
    if (bounds && time > bounds[1]) break;
    while (benchmarkIndex < benchmark.length && benchmark[benchmarkIndex][0] < time) benchmarkIndex++;
    const point = benchmark[benchmarkIndex];
    if (!point) break;
    if (point[0] !== time) continue;
    const match = { time, equity: value, benchmark: 1 + point[1] / 100 };
    first ??= match;
    if (last && time - last.time === dayMS && last.equity > 0) {
      active.push((value / last.equity - match.benchmark / last.benchmark) * 100);
    }
    last = match;
  }
  if (!first || !last || first.time === last.time || first.equity <= 0) return null;
  const strategyReturn = (last.equity / first.equity - 1) * 100;
  const benchmarkReturn = (last.benchmark / first.benchmark - 1) * 100;
  const excess = strategyReturn - benchmarkReturn;
  if (![strategyReturn, benchmarkReturn, excess].every(Number.isFinite)) return null;
  const { mean, deviation } = summarize(active);
  const annualizedDeviation = deviation === null ? null : deviation * yearScale;
  const ratio = mean !== null && deviation ? mean / deviation * yearScale : null;
  return {
    start: first.time, end: last.time, strategyReturn, benchmarkReturn, excess, activeCount: active.length,
    trackingError: annualizedDeviation !== null && Number.isFinite(annualizedDeviation) ? annualizedDeviation : null,
    informationRatio: ratio !== null && Number.isFinite(ratio) ? ratio : null
  };
}
