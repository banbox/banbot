<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import type { FactorPosition } from '$lib/results/live-api';
	import { Trunc } from '$lib/ui';
	import { fmtNum } from '$lib/format';

	let { positions }: { positions: FactorPosition[] } = $props();
</script>

{#if positions.length}
	<div class="bb-scroll-x max-h-[75vh] overflow-auto">
		<table class="table table-sm table-pin-rows">
			<thead>
				<tr>
					<th>{m.result_strategy_id()}</th>
					<th>{m.factor_instrument()}</th>
					<th>{m.factor_sid()}</th>
					<th class="num">{m.factor_target_steps()}</th>
					<th class="num">{m.factor_actual_steps()}</th>
					<th class="num">{m.factor_delta_steps()}</th>
				</tr>
			</thead>
			<tbody>
				{#each positions as row (JSON.stringify([row.strategy, row.instrument, row.sid]))}
					<tr>
						<td><Trunc text={row.strategy} max="12rem" /></td>
						<td class="font-medium whitespace-nowrap">{row.instrument}</td>
						<td class="bb-muted">{row.sid}</td>
						<td class="num">{fmtNum(row.target_steps, { digits: 8 })}</td>
						<td class="num">{fmtNum(row.actual_steps, { digits: 8 })}</td>
						<td
							class="num"
							class:text-warning={row.delta_steps !== null && row.delta_steps !== '0'}
							class:font-medium={row.delta_steps !== null && row.delta_steps !== '0'}
							>{fmtNum(row.delta_steps, { digits: 8 })}</td
						>
					</tr>
				{/each}
			</tbody>
		</table>
	</div>
{:else}
	<p class="text-[0.8125rem] bb-muted" role="status">{m.factor_no_positions()}</p>
{/if}
