import type { InOutOrder } from '$lib/order';
import type { SignalRecord } from '$lib/backtest/signals';
import { csvCell } from './research.ts';

type Cell = string | number | boolean | string[] | null;
export type ExportRow = Record<string, Cell>;
export type ExportFormat = 'csv' | 'json';
export type ReportOrder = InOutOrder & { resultIndex?: number };

export function serializeReport(rows: ExportRow[], format: ExportFormat): string {
  if (format === 'json') return JSON.stringify(rows, null, 2) + '\n';
  const columns = [...new Set(rows.flatMap(Object.keys))];
  const lines = rows.map(row => columns.map(column => {
    const value = row[column];
    if (typeof value === 'string') return csvCell(value);
    if (Array.isArray(value)) return csvCell(JSON.stringify(value));
    return value ?? '';
  }).join(','));
  return [columns.map(csvCell).join(','), ...lines].join('\r\n') + '\r\n';
}

export function orderExportRows(orders: ReportOrder[]): ExportRow[] {
  return orders.map(order => ({
    order_id: order.id,
    result_index: order.resultIndex ?? null,
    symbol: order.symbol,
    timeframe: order.timeframe,
    strategy: order.strategy,
    direction: order.short ? 'short' : 'long',
    status: order.status,
    leverage: order.leverage,
    entry_time_ms: order.enter_at,
    entry_tag: order.enter_tag,
    entry_price: order.enter?.price ?? null,
    entry_amount: order.enter?.amount ?? null,
    entry_average: order.enter?.average ?? null,
    entry_filled: order.enter?.filled ?? null,
    entry_fee: order.enter?.fee ?? null,
    entry_fee_currency: order.enter?.fee_type ?? null,
    exit_time_ms: order.exit_at || null,
    exit_tag: order.exit_tag,
    exit_price: order.exit?.price ?? null,
    exit_amount: order.exit?.amount ?? null,
    exit_average: order.exit?.average ?? null,
    exit_filled: order.exit?.filled ?? null,
    exit_fee: order.exit?.fee ?? null,
    exit_fee_currency: order.exit?.fee_type ?? null,
    profit: order.profit,
    profit_rate: order.profit_rate
  }));
}

export function fillSummaryRows(orders: ReportOrder[]): ExportRow[] {
  return orders.flatMap(order => (['entry', 'exit'] as const).flatMap(action => {
    const leg = action === 'entry' ? order.enter : order.exit;
    if (!leg || !(leg.filled > 0)) return [];
    return [{
      order_id: order.id,
      result_index: order.resultIndex ?? null,
      symbol: order.symbol,
      timeframe: order.timeframe,
      strategy: order.strategy,
      action,
      side: leg.side,
      last_update_ms: leg.update_at || null,
      quantity: leg.filled,
      average_price: leg.average > 0 ? leg.average : null,
      fee: leg.fee,
      fee_currency: leg.fee_type
    }];
  }));
}

export function recordedFillRows(records: SignalRecord[]): ExportRow[] {
  return records.filter(record => record.kind === 'fill').map(record => ({
    order_ids: record.order_ids ?? [],
    symbol: record.symbol,
    timeframe: record.timeframe,
    strategy: record.strategy,
    account: record.account,
    direction: record.direction,
    action: record.action,
    reason: record.reason,
    time_ms: record.time_ms,
    price: record.price ?? null,
    quantity: record.amount ?? null
  }));
}

export function metricExportRows(metrics: Record<string, number | null | undefined>): ExportRow[] {
  return Object.entries(metrics).map(([metric, value]) => ({ metric, value: value ?? null }));
}
