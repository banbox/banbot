<script lang="ts">
	// Entries the strategies asked a model for, since the start of the run.
	import * as m from '$lib/paraglide/messages.js';
	import { fmtNum } from '$lib/format';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { Notice, Panel } from '$lib/ui';
	import Failure from './Failure.svelte';
	import type { AdviceStatus } from './logic';
	import { proposalBreakerLabel, proposalLabel, usd } from './labels';

	let { status }: { status: AdviceStatus } = $props();
	const propose = $derived(status.propose);
	const refused = $derived(Object.entries(propose?.refused ?? {}));
</script>

{#if propose}
	<Panel title={m.advice_propose_title()} hint={m.advice_propose_hint()}>
		<div class="flex flex-col gap-3 text-[0.8125rem]">
			{#if propose.shadow}
				<p class="bb-muted">{m.advice_propose_shadow()}</p>
			{/if}
			{#if propose.breaker}
				<Notice tone="warn" title={m.advice_breaker()}>
					<div>{proposalBreakerLabel(propose.breaker)}</div>
					<div>{m.advice_until({ time: fmtTime(propose.breaker_until_ms, $displayTimezone) })}</div>
				</Notice>
			{/if}
			<p class="tabular-nums">
				{m.advice_propose_counts({
					asked: propose.asked,
					answered: propose.answered,
					none: propose.none,
					failed: propose.failed,
					entered: propose.entered
				})}
			</p>
			{#if propose.calls_per_run > 0}
				<p class="tabular-nums">
					{m.advice_propose_run_calls({ used: propose.run_calls, limit: propose.calls_per_run })}
				</p>
			{/if}
			{#if propose.usd_per_run > 0}
				<p class="tabular-nums">
					{m.advice_propose_run_cost({
						used: usd(propose.run_usd),
						limit: usd(propose.usd_per_run)
					})}
				</p>
			{/if}
			{#if refused.length}
				<div>
					<h3 class="font-semibold">{m.advice_propose_refused()}</h3>
					<ul class="flex flex-wrap gap-x-4 tabular-nums">
						{#each refused as [code, count] (code)}
							<li>{proposalLabel(code)}: {fmtNum(count, { digits: 0 })}</li>
						{/each}
					</ul>
				</div>
			{/if}
			{#if propose.last_refusal}
				<p class="bb-muted tabular-nums">
					{m.advice_propose_last({
						reason: proposalLabel(propose.last_refusal),
						time: fmtTime(propose.last_refusal_ms, $displayTimezone)
					})}
				</p>
			{/if}
			{#if propose.last_error}<Failure last error={propose.last_error} />{/if}
		</div>
	</Panel>
{/if}
