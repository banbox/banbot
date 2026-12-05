<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import type { FactorPosition } from '$lib/results/live-api';

	let { positions }: { positions: FactorPosition[] } = $props();
</script>

{#if positions.length}
	<div class="max-h-[75vh] overflow-auto">
		<table class="table table-sm table-pin-rows">
			<thead><tr><th>{m.result_strategy_id()}</th><th>{m.factor_instrument()}</th><th>SID</th><th class="text-right">{m.factor_target_steps()}</th><th class="text-right">{m.factor_actual_steps()}</th><th class="text-right">{m.factor_delta_steps()}</th></tr></thead>
			<tbody>
				{#each positions as row (JSON.stringify([row.strategy, row.instrument, row.sid]))}
					<tr><td>{row.strategy}</td><td>{row.instrument}</td><td>{row.sid}</td><td class="text-right font-mono">{row.target_steps ?? '—'}</td><td class="text-right font-mono">{row.actual_steps ?? '—'}</td><td class="text-right font-mono" class:text-warning={row.delta_steps !== null && row.delta_steps !== '0'}>{row.delta_steps ?? '—'}</td></tr>
				{/each}
			</tbody>
		</table>
	</div>
{:else}
	<p>{m.factor_no_positions()}</p>
{/if}
