<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { rejectLabel } from '$lib/dash/reject-label';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { Panel } from '$lib/ui';
	import Text from './Text.svelte';
	import type { AdviceStatus } from './logic';

	let { status, show }: { status: AdviceStatus; show: (id: string) => void } = $props();
	const today = $derived(status.refused_today);
	const reasons = $derived(Object.entries(today?.by_reason ?? {}));
	const run = $derived(status.entries);
</script>

<!-- in mode shadow nothing is refused -->
{#if status.mode === 'paper'}
	<Panel title={m.ux8_refused_title()} hint={m.ux8_refused_hint()}>
		<div class="flex flex-col gap-2 text-[0.8125rem]">
			{#if !today}
				<p class="bb-muted">{m.ux8_refused_unknown()}</p>
			{:else if !reasons.length}
				<p class="bb-muted">{m.ux8_refused_none()}</p>
			{:else}
				<ul class="flex flex-col gap-1">
					{#each reasons as [code, count] (code)}
						<li>
							<span class="font-semibold">{rejectLabel(code)}</span>
							<code class="bb-subtle text-xs">{code}</code>:
							<span class="tabular-nums">{m.ux8_refused_total({ count })}</span>
						</li>
					{/each}
				</ul>
				<ul class="divide-y divide-base-300">
					{#each today.items as item (`${item.record_id} ${item.instrument} ${item.side} ${item.reason}`)}
						<li class="flex flex-wrap items-center gap-x-3 gap-y-1 py-1">
							<span class="tabular-nums">{fmtTime(item.last_ms, $displayTimezone)}</span>
							<span class="break-all"><Text text={item.instrument} limit={60} /></span>
							<span class="bb-muted">{item.side}</span>
							<span>{rejectLabel(item.reason)}</span>
							<span class="tabular-nums">×{item.count}</span>
							{#if item.record_id}
								<button
									type="button"
									class="link link-primary text-xs"
									onclick={() => show(item.record_id)}>{m.ux8_refused_decision()}</button
								>
							{/if}
						</li>
					{/each}
				</ul>
				{#if today.more}<p class="bb-muted text-xs">{m.ux8_refused_more()}</p>{/if}
				{#if today.earlier}<p class="bb-muted text-xs">{m.ux8_refused_earlier()}</p>{/if}
			{/if}
			{#if run}
				<p class="bb-muted text-xs">{m.ux8_refused_run(run)}</p>
			{/if}
		</div>
	</Panel>
{/if}
