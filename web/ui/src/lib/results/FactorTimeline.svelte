<script lang="ts">
	import { fmtDateStr } from '$lib/dateutil';
	import * as m from '$lib/paraglide/messages.js';
	import { displayTimezone } from '$lib/stores/timezone';
	import { getFactorTimeline, type FactorTimeline } from './api';
	import { factorTargets, factorValue } from './report';

	let { taskID, resultIndex }: { taskID: string; resultIndex: number } = $props();
	let open = $state(false);
	let offset = $state(0);
	let line = $state(0);
	let timeline = $state<FactorTimeline>();
	let pending = $state(false);
	let error = $state('');
	const targets = $derived(factorTargets(timeline?.decision));

	$effect(() => {
		if (!open) return;
		let active = true;
		error = '';
		pending = true;
		getFactorTimeline(taskID, resultIndex, offset, line).then(
			(data) => {
				if (!active) return;
				timeline = data;
				pending = false;
			},
			(err: Error) => {
				if (!active) return;
				error = err.message;
				pending = false;
			}
		);
		return () => { active = false; };
	});

	function move(next: number) {
		line = 0;
		offset = next;
	}
</script>

<details bind:open class="border-t border-base-300 pt-3">
	<summary class="cursor-pointer font-semibold">{m.factor_timeline()}</summary>
	<div class="mt-3 space-y-3">
		{#if pending}<p role="status">{m.factor_loading()}</p>{/if}
		{#if error}<p role="alert" class="text-error">{error}</p>{/if}
		{#if timeline}
			{#if timeline.partial}<p role="status" class="text-warning">{m.factor_partial()}</p>{/if}
			{#if timeline.decisions.length}
				<div class="flex flex-wrap items-end gap-2">
					<label class="grid gap-1 text-sm">
						{m.factor_rebalance()}
					<select class="select select-sm" bind:value={line} disabled={pending}>
							<option value={0}>{m.factor_select_rebalance()}</option>
							{#each timeline.decisions as decision (decision.line)}
								<option value={decision.line}>
									{fmtDateStr(decision.time, undefined, $displayTimezone)} · {decision.line}
								</option>
							{/each}
						</select>
					</label>
					<button class="btn btn-sm" disabled={pending || offset === 0} onclick={() => move(Math.max(0, offset - 50))}>{m.factor_previous()}</button>
					<button class="btn btn-sm" disabled={pending || !timeline.more} onclick={() => move(offset + 50)}>{m.factor_next()}</button>
				</div>
			{:else}<p>{m.factor_no_decisions()}</p>{/if}
			{#if timeline.decision && !pending && !error}
				<h5 class="font-semibold">{m.factor_targets()}</h5>
				{#if targets.length}
					<div class="max-h-72 overflow-auto">
						<table class="table table-xs table-pin-rows">
							<thead><tr><th>SID</th><th>{m.factor_basis()}</th><th>{m.factor_value()}</th></tr></thead>
							<tbody>
								{#each targets as target (target.sid)}
								<tr><td>{target.sid}</td><td>{target.basis}</td><td class="font-mono">{typeof target.value === 'string' ? target.value : factorValue(target.value)}</td></tr>
								{/each}
							</tbody>
						</table>
					</div>
				{:else}<p>{m.factor_empty_target()}</p>{/if}
				<details>
					<summary class="cursor-pointer">{m.factor_decision_event()}</summary>
					<pre class="max-h-72 overflow-auto p-2 text-xs">{JSON.stringify(timeline.decision, null, 2)}</pre>
				</details>
				<details>
					<summary class="cursor-pointer">{m.factor_acceptance_event()}</summary>
					{#if timeline.acceptance}<pre class="max-h-72 overflow-auto p-2 text-xs">{JSON.stringify(timeline.acceptance, null, 2)}</pre>
					{:else}<p>{m.factor_no_acceptance()}</p>{/if}
				</details>
				<h5 class="font-semibold">{m.factor_snapshot()}</h5>
				{#if timeline.ambiguous}<p role="status" class="text-warning">{m.factor_ambiguous()}</p>
				{:else if timeline.panel?.length}
					{#if timeline.panelTruncated}<p role="status" class="text-warning">{m.factor_panel_truncated()}</p>{/if}
					<div class="max-h-72 overflow-auto">
						<table class="table table-xs table-pin-rows">
							<thead><tr><th>SID</th><th>{m.result_column()}</th><th>{m.factor_value()}</th><th>{m.factor_validity()}</th></tr></thead>
							<tbody>
								{#each timeline.panel as row ([row.SID, row.Column].join(':'))}
									<tr><td>{row.SID}</td><td>{row.Column}</td><td class="font-mono">{factorValue(row.Value)}</td><td>{row.Validity}</td></tr>
								{/each}
							</tbody>
						</table>
					</div>
				{:else}<p>{m.factor_no_snapshot()}</p>{/if}
			{/if}
			{#if timeline.resolved}
				<details>
					<summary class="cursor-pointer">{m.preflight_resolved()}</summary>
					<pre class="max-h-72 overflow-auto p-2 text-xs">{JSON.stringify(timeline.resolved, null, 2)}</pre>
				</details>
			{/if}
		{/if}
	</div>
</details>
