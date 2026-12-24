export interface RunCardFigure {
	estimate?: boolean;
	profit?: number;
	profit_pct?: number;
	reason?: string;
}

export interface RunCard {
	schema_version: 1;
	engine: { version: string; bt_feature_level: number };
	strategy_source: { hash?: string; files?: number; reason?: string };
	config_hash?: string;
	data: { start_ms: number; end_ms: number; symbol_count: number; symbols_hash?: string };
	assumptions: {
		leverage: number;
		fee_total: number;
		fee_rate?: number;
		slippage_bps: number;
		delist_penalty_bps: number;
		order_latency_secs: number;
		funding: { modes: string[]; apr: number; net_paid: number };
		intrabar_policy?: string;
		bt_compat?: string;
	};
	determinism: { level: 'ordered' | 'strict'; data_pinned: boolean };
	warnings: string[];
	robustness: {
		sharpe_interval: {
			method: string;
			level: number;
			samples: number;
			block_len?: number;
			resamples: number;
			sharpe?: number;
			lower?: number;
			upper?: number;
			reason?: string;
		};
		zero_cost: RunCardFigure;
		without_top: (RunCardFigure & {
			kind: 'top_symbols' | 'top_trades';
			k: number;
			removed?: number;
			symbols?: string[];
		})[];
	};
}

/** Returns the card of a report detail response, or null when the report has none of a known schema. */
export function readRunCard(value: unknown): RunCard | null {
	const card = value as RunCard | null | undefined;
	return card?.schema_version === 1 && card.robustness?.sharpe_interval && card.assumptions
		? card
		: null;
}
