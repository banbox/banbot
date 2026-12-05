export interface SignalRecord {
  kind: 'signal' | 'fill';
  symbol: string;
  timeframe: string;
  strategy: string;
  account: string;
  direction: 'long' | 'short' | 'both';
  action: 'entry' | 'exit';
  reason: string;
  status?: 'accepted' | 'rejected';
  rejection?: string;
  time_ms: number;
  bar_ms?: number;
  order_ids?: string[];
  price?: number;
  amount?: number;
}

export interface SignalQuery {
  task_id: string;
  symbol?: string;
  timeframe?: string;
  start_ms?: number;
  end_ms?: number;
}

export interface SignalPage {
  available: boolean;
  version?: number;
  records: SignalRecord[];
  next_cursor?: string;
}

export function readSignalPage(response: { code: number } & Partial<SignalPage>, cursor?: string): SignalPage {
  const { code, available, records, next_cursor, version } = response;
  if (code !== 200 || typeof available !== 'boolean' || !Array.isArray(records) ||
      (next_cursor && (typeof next_cursor !== 'string' || next_cursor === cursor))) {
    throw new Error(`Invalid backtest signals response (${code})`);
  }
  return { available, records, next_cursor, version };
}

function orderKeys(record: SignalRecord) {
  return (record.order_ids ?? []).filter(Boolean).map(id => JSON.stringify([
    record.account, record.symbol, record.timeframe, record.action, id,
    record.action === 'exit' ? record.reason : null
  ]));
}

export function fillDelays(records: SignalRecord[]) {
  const fills = new Map<string, number[]>();
  for (const record of records) {
    if (record.kind !== 'fill') continue;
    for (const key of orderKeys(record)) {
      const times = fills.get(key) ?? [];
      times.push(record.time_ms);
      fills.set(key, times);
    }
  }
  const delays = new Map<SignalRecord, number>();
  for (const record of records) {
    if (record.kind !== 'signal' || record.status !== 'accepted') continue;
    let first = Infinity;
    for (const key of orderKeys(record)) {
      for (const time of fills.get(key) ?? []) {
        if (time >= record.time_ms && time < first) first = time;
      }
    }
    if (first !== Infinity) delays.set(record, first - record.time_ms);
  }
  return delays;
}

export function signalBarTime(record: SignalRecord) {
  return record.kind === 'signal' ? record.bar_ms : record.time_ms;
}

export function candleMarks(records: SignalRecord[], bars: readonly { timestamp: number; high: number; low: number }[], step: number) {
  const indices = new Map(bars.map((bar, index) => [bar.timestamp, index]));
  const marks = new Map<string, { kind: SignalRecord['kind']; timestamp: number; value: number; count: number; rejected: number }>();
  for (const record of records) {
    const time = signalBarTime(record);
    if (time === undefined) continue;
    let index = indices.get(time) ?? -1;
    if (record.kind === 'fill' && index < 0) {
      // Find the last candle before the fill, including non-epoch-aligned candles.
      let low = 0;
      let high = bars.length;
      while (low < high) {
        const middle = (low + high) >>> 1;
        if (bars[middle].timestamp < time) low = middle + 1;
        else high = middle;
      }
      index = low - 1;
    }
    const bar = bars[index];
    if (!bar || time >= bar.timestamp + step) continue;
    const { kind } = record;
    const key = `${kind}:${bar.timestamp}`;
    const mark = marks.get(key) ?? {
      kind, timestamp: bar.timestamp, value: kind === 'signal' ? bar.high : bar.low, count: 0, rejected: 0
    };
    mark.count++;
    if (record.status === 'rejected') mark.rejected++;
    marks.set(key, mark);
  }
  return [...marks.values()];
}
