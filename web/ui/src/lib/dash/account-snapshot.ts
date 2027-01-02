// Account views of the multi-market dashboard: the per-currency account snapshot
// (GET /api/bot/account_snapshot), the live alerts derived from the execution status and the typed
// order-rejection codes. Pure functions only; texts come from the caller's i18n.

export interface CashRow {
	currency: string;
	total: number;
	free: number;
	frozen: number;
	unsettled: number;
	receivable: number;
	margin: number | null;
	unrealized: number | null;
	rate: number | null;
	total_base: number | null;
	free_base: number | null;
}

export interface SideRow {
	qty: number;
	sellable: number;
	today: number;
	yesterday: number;
	frozen: number;
	locked: number;
	cost: number;
	avg_price: number | null;
}

export interface PositionRow {
	instrument: string;
	symbol?: string;
	currency: string;
	long: SideRow;
	short: SideRow;
	mark: number | null;
	value: number | null;
	value_base: number | null;
	unrealized: number | null;
	unrealized_base: number | null;
	buckets_assumed?: boolean;
}

export interface InstrumentFacts {
	symbol: string;
	asset: string;
	kind: string;
	market: string;
	venue: string;
}

export interface AccountSnapshot {
	account: string;
	source: 'ledger' | 'execution' | 'hub' | 'wallet';
	positions_available: boolean;
	buckets_known: boolean;
	base: string;
	cash: CashRow[];
	positions: PositionRow[];
	equity: number | null;
	missing_rates?: string[];
	missing_marks?: string[];
	instruments?: Record<string, InstrumentFacts>;
}

/** One displayed holding: a direction of a position. */
export interface HoldingRow {
	key: string;
	position: PositionRow;
	direction: 'long' | 'short';
	side: SideRow;
	facts?: InstrumentFacts;
}

const num = (v: unknown): number | null => (typeof v === 'number' && Number.isFinite(v) ? v : null);

/** Reads a snapshot response; a payload without cash rows is not a snapshot. */
export function readAccountSnapshot(value: unknown): AccountSnapshot | null {
	if (!value || typeof value !== 'object') return null;
	const raw = value as Record<string, unknown>;
	if (!Array.isArray(raw.cash) || typeof raw.base !== 'string') return null;
	const cash = (raw.cash as Record<string, unknown>[]).map((c) => ({
		currency: String(c.currency ?? ''),
		total: num(c.total) ?? 0,
		free: num(c.free) ?? 0,
		frozen: num(c.frozen) ?? 0,
		unsettled: num(c.unsettled) ?? 0,
		receivable: num(c.receivable) ?? 0,
		margin: num(c.margin),
		unrealized: num(c.unrealized),
		rate: num(c.rate),
		total_base: num(c.total_base),
		free_base: num(c.free_base)
	}));
	const side = (s: unknown): SideRow => {
		const r = (s ?? {}) as Record<string, unknown>;
		return {
			qty: num(r.qty) ?? 0,
			sellable: num(r.sellable) ?? 0,
			today: num(r.today) ?? 0,
			yesterday: num(r.yesterday) ?? 0,
			frozen: num(r.frozen) ?? 0,
			locked: num(r.locked) ?? 0,
			cost: num(r.cost) ?? 0,
			avg_price: num(r.avg_price)
		};
	};
	const positions = ((raw.positions as Record<string, unknown>[] | null) ?? []).map((p) => ({
		instrument: String(p.instrument ?? ''),
		symbol: typeof p.symbol === 'string' ? p.symbol : undefined,
		currency: String(p.currency ?? ''),
		long: side(p.long),
		short: side(p.short),
		mark: num(p.mark),
		value: num(p.value),
		value_base: num(p.value_base),
		unrealized: num(p.unrealized),
		unrealized_base: num(p.unrealized_base),
		buckets_assumed: p.buckets_assumed === true
	}));
	return {
		account: String(raw.account ?? ''),
		source: (raw.source as AccountSnapshot['source']) ?? 'ledger',
		positions_available: raw.positions_available === true,
		buckets_known: raw.buckets_known === true,
		base: raw.base,
		cash,
		positions,
		equity: num(raw.equity),
		missing_rates: Array.isArray(raw.missing_rates) ? (raw.missing_rates as string[]) : [],
		missing_marks: Array.isArray(raw.missing_marks) ? (raw.missing_marks as string[]) : [],
		instruments: (raw.instruments as Record<string, InstrumentFacts> | undefined) ?? {}
	};
}

/**
 * The account total in the base currency. A currency without a rate is never counted as 0: when any
 * cash row lacks a base value the total is unavailable and the currencies are listed.
 */
export function baseTotal(snapshot: AccountSnapshot): {
	value: number | null;
	missing: string[];
} {
	const missing = snapshot.cash
		.filter((c) => c.total_base == null && c.total !== 0)
		.map((c) => c.currency);
	if (missing.length) return { value: null, missing };
	return { value: snapshot.cash.reduce((sum, c) => sum + (c.total_base ?? 0), 0), missing: [] };
}

/** The long and short side of every position that holds something, long first. */
export function holdings(snapshot: AccountSnapshot): HoldingRow[] {
	const rows: HoldingRow[] = [];
	for (const position of snapshot.positions) {
		const facts = snapshot.instruments?.[position.instrument];
		for (const direction of ['long', 'short'] as const) {
			const side = position[direction];
			if (side.qty === 0) continue;
			rows.push({
				key: `${position.instrument}/${direction}`,
				position,
				direction,
				side,
				facts
			});
		}
	}
	return rows;
}

/** An asset class and contract form, "stock / spot"; empty without facts. */
export function factsText(facts?: InstrumentFacts): string {
	if (!facts) return '';
	return [facts.asset, facts.kind].filter(Boolean).join(' / ');
}

/** Leverage is only worth showing where it is a real multiplier: spot and cash instruments report 1. */
export function leverageText(leverage: number | null | undefined): string {
	return typeof leverage === 'number' && Number.isFinite(leverage) && leverage > 1
		? `${leverage}x`
		: '';
}

export type AlertKind = 'risk_frozen' | 'settlement' | 'order_halt' | 'roll_failed' | 'exit_lost';

export interface LiveAlert {
	kind: AlertKind;
	/** settlement: the failing event; order_halt: sent/limit; roll_failed: from -> to */
	detail: string;
	sinceMS?: number;
}

interface StatusLike {
	risk_frozen?: boolean | null;
	account_ready?: boolean | null;
	no_trade?: boolean;
	entry_gate?: { allow_open: boolean; reasons?: { code: string }[] | null } | null;
	settlement?: {
		degraded?: boolean;
		robot?: { Degraded?: boolean; Event?: string; Cause?: string; Since?: number } | null;
		hub?: { Degraded?: boolean; Failing?: { EventID?: string; Kind?: string }[] | null } | null;
	} | null;
	order_halt?: {
		halted: boolean;
		since_ms?: number;
		sent?: number;
		limit?: number;
		window_ms?: number;
	} | null;
	exit_alerts?:
		| {
				instrument: string;
				strategy: string;
				code: string;
				retried?: boolean;
				at_ms: number;
		  }[]
		| null;
	roll_failures?:
		{ from: string; to?: string; strategy: string; reason?: string; at_ms?: number }[] | null;
}

/** Why new entries cannot be placed now, whatever the robot's own entry pause says: stable codes, in the
 * order an operator has to act on them. */
export type EntryBlockCode =
	| 'no_trade'
	| 'risk_frozen'
	| 'account_not_ready'
	| 'order_rate_halt'
	| 'operator'
	| 'loss_stop'
	| 'maintenance_margin'
	| 'gate';

export function entryBlockReasons(status: StatusLike | null | undefined): EntryBlockCode[] {
	const codes = new Set<EntryBlockCode>();
	if (status?.no_trade) codes.add('no_trade');
	if (status?.risk_frozen === true) codes.add('risk_frozen');
	if (status?.account_ready === false) codes.add('account_not_ready');
	if (status?.order_halt?.halted === true) codes.add('order_rate_halt');
	if (status?.entry_gate?.allow_open === false) {
		const reasons = status.entry_gate.reasons ?? [];
		if (!reasons.length) codes.add('gate');
		for (const { code } of reasons) {
			codes.add(
				code === 'operator' ||
					code === 'loss_stop' ||
					code === 'maintenance_margin' ||
					code === 'order_rate_halt'
					? code
					: 'gate'
			);
		}
	}
	return [...codes];
}

/** Whether the account refuses new entries. */
export function accountEntryBlocked(status: StatusLike | null | undefined): boolean {
	return entryBlockReasons(status).length > 0;
}

/** Visible alerts of the execution status: risk freeze, settlement degraded, order guard halted, roll failed. */
export function liveAlerts(status: StatusLike | null | undefined): LiveAlert[] {
	const alerts: LiveAlert[] = [];
	if (!status) return alerts;
	if (status.risk_frozen === true) alerts.push({ kind: 'risk_frozen', detail: '' });
	const s = status.settlement;
	if (s?.degraded || s?.robot?.Degraded || s?.hub?.Degraded) {
		const robot = s?.robot;
		const failing = s?.hub?.Failing?.[0];
		const detail =
			[robot?.Event || failing?.EventID, robot?.Cause].filter(Boolean).join(': ') ||
			failing?.Kind ||
			'';
		alerts.push({ kind: 'settlement', detail, sinceMS: robot?.Since || undefined });
	}
	const halt = status.order_halt;
	if (halt?.halted) {
		const windowSecs = halt.window_ms ? Math.round(halt.window_ms / 1000) : 0;
		alerts.push({
			kind: 'order_halt',
			detail: halt.limit ? `${halt.limit}/${windowSecs}s` : '',
			sinceMS: halt.since_ms || undefined
		});
	}
	for (const roll of status.roll_failures ?? []) {
		alerts.push({
			kind: 'roll_failed',
			detail: `${roll.from}${roll.to ? ' -> ' + roll.to : ''} (${roll.strategy})${roll.reason ? ': ' + roll.reason : ''}`,
			sinceMS: roll.at_ms || undefined
		});
	}
	// newest first; only the last few, the rest are in the log
	for (const exit of [...(status.exit_alerts ?? [])].reverse().slice(0, 3)) {
		alerts.push({
			kind: 'exit_lost',
			detail: `${exit.instrument} (${exit.strategy}) · ${exit.code}`,
			sinceMS: exit.at_ms || undefined
		});
	}
	return alerts;
}

/** Typed rejection codes with a translated label; any other code is shown as it is. */
export const rejectCodes = [
	'insufficient_funds',
	'session_closed',
	'unknown_instrument',
	'position_closed',
	'expired',
	'price_off_tick',
	'no_margin_model',
	'underlying_unavailable',
	'order_halted',
	'limit_off_tick',
	'risk_limit',
	'spot_short',
	'no_short',
	'bad_input',
	'suspended',
	'close_only',
	'not_sellable',
	'exceeds_sellable',
	'below_lot',
	'below_min_qty',
	'below_min_notional',
	'limit_up',
	'limit_down',
	'self_cross',
	'admission_limit',
	'entries_closed',
	'account_not_ready',
	'stale_entry',
	'entry_before_unfreeze',
	'fx_unavailable',
	'value_unavailable',
	'rounds_to_zero',
	'roll_close_deferred',
	'roll_close_failed',
	'protection_not_applied',
	'order_edit_not_applied',
	'bad_trigger',
	'venue_refused',
	'venue_insufficient_funds',
	'venue_insufficient_margin',
	'venue_risk_limit',
	'venue_precision',
	'venue_reduce_only',
	'venue_would_trigger',
	'venue_not_tradable',
	'venue_account_restricted',
	'venue_position_mode',
	'venue_throttled',
	'venue_unknown_outcome',
	'advice_direction',
	'advice_stale',
	'advice_scale_zero',
	'advice_miss',
	'advice_invalid',
	'advice_cooldown',
	'insufficient_funds_pending',
	'pair_banned',
	'no_order_mode',
	'account_entry_disabled',
	'max_open_orders',
	'max_simul_open',
	'strategy_max_open',
	'strategy_max_simul_open',
	'open_disabled',
	'size_rejected',
	'ladder_unsupported',
	'venue_minimum',
	'invalid_request',
	'instrument_not_traded',
	'entry_failed',
	'not_processed'
] as const;

/** Rejection counts sorted by count (descending), then code; invalid counts are dropped. */
export function rejectRows(counts: unknown): { code: string; count: number }[] {
	if (!counts || typeof counts !== 'object') return [];
	return Object.entries(counts as Record<string, unknown>)
		.filter(([, n]) => typeof n === 'number' && Number.isFinite(n) && n > 0)
		.map(([code, count]) => ({ code, count: count as number }))
		.sort((a, b) => b.count - a.count || a.code.localeCompare(b.code));
}
