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
}

export async function getFactorState(): Promise<FactorState> {
	const response = await getAccApi('/factor_state');
	if (response.code === 404) return { enabled: false, ledger_ready: false, rebalance_ms: 0, positions: [] };
	if (response.code !== 200 || !Array.isArray(response.positions)) {
		throw new Error(response.msg || String(response.code));
	}
	return response as typeof response & FactorState;
}

const readyAccount = derived([acc, site], ([$acc, $site]) =>
	$site.apiReady && $acc.token ? $acc.id : ''
);

export const factorMenuEnabled = derived(readyAccount, (id, set) => {
	let active = true;
	set(false);
	if (id) {
		const refresh = () => getFactorState().then(
			(state) => { if (active) set(state.enabled); },
			() => {}
		);
		void refresh();
		const timer = setInterval(refresh, 30_000);
		return () => { active = false; clearInterval(timer); };
	}
}, false);
