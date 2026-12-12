import { getAccApi } from '$lib/netio';
import { acc } from '$lib/dash/store';
import { site } from '$lib/stores/site';
import { derived } from 'svelte/store';

export interface FactorPosition {
	strategy: string;
	instrument: string;
	sid: number;
	target_steps: string | null;
	actual_steps: string | null;
	delta_steps: string | null;
}

export interface FactorState {
	enabled: boolean;
	ledger_ready: boolean;
	rebalance_ms: number;
	positions: FactorPosition[];
	hub?: boolean;
	pair_states?: {
		strategy: string;
		available: boolean;
		pairs:
			| {
					kind: 'static' | 'rolling' | 'basket';
					id: string;
					symbols: string[];
					position: number;
					exit_only: boolean;
					unavailable?: string;
					unavailable_leg?: string;
			  }[]
			| null;
	}[];
}

export async function getFactorState(includePairs = true): Promise<FactorState> {
	// The server pages positions first, then model pairs; follow the cursor and merge the pages.
	let state: FactorState | undefined;
	let cursor: string | undefined;
	do {
		const response = await getAccApi('/factor_state', {
			limit: 200,
			cursor,
			include_pairs: includePairs ? undefined : 0
		});
		if (response.code === 404)
			return { enabled: false, ledger_ready: false, rebalance_ms: 0, positions: [] };
		if (response.code !== 200 || !Array.isArray(response.positions)) {
			throw new Error(response.msg || String(response.code));
		}
		const page = response as typeof response & FactorState;
		if (!state) {
			state = page;
		} else {
			state.positions = [...state.positions, ...page.positions];
			for (const strategy of page.pair_states ?? []) {
				const known = state.pair_states?.find((item) => item.strategy === strategy.strategy);
				if (known) known.pairs = [...(known.pairs ?? []), ...(strategy.pairs ?? [])];
				else state.pair_states = [...(state.pair_states ?? []), strategy];
			}
		}
		cursor = (response.next_cursor as string | undefined) || undefined;
	} while (cursor);
	return state;
}

const readyAccount = derived([acc, site], ([$acc, $site]) =>
	$site.apiReady && $acc.token ? $acc.id : ''
);

export const factorMenuEnabled = derived(
	readyAccount,
	(id, set) => {
		let active = true;
		set(false);
		if (id) {
			const refresh = () =>
				getFactorState(false).then(
					(state) => {
						if (active) set(state.enabled);
					},
					() => {}
				);
			void refresh();
			const timer = setInterval(refresh, 30_000);
			return () => {
				active = false;
				clearInterval(timer);
			};
		}
	},
	false
);
