<script lang="ts">
	import { page } from '$app/state';
	import * as m from '$lib/paraglide/messages';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import Icon from '$lib/Icon.svelte';
	import { acc } from './store';
	import {
		diagnosticHref,
		diagnosticPages,
		readDiagnostics,
		type DiagnosticContext,
		type DiagnosticPage
	} from './diagnostics';

	let {
		current,
		selection,
		compact = false,
		targets = diagnosticPages,
		name
	}: {
		current: DiagnosticPage;
		selection?: DiagnosticContext;
		compact?: boolean;
		targets?: readonly DiagnosticPage[];
		/** tells apart two instances that have the same scope */
		name?: string;
	} = $props();
	const context = $derived({
		...(typeof window !== 'undefined' ? readDiagnostics(page.url.searchParams) : {}),
		...selection
	});
	const labels = {
		strat_job: m.strat_job,
		order: m.order,
		kline: m.kline,
		series: m.diag_series,
		log: m.logs,
		audit: m.live_audit,
		exec: m.exec_title
	};
	const scope = $derived(
		[context.pair, context.tf, context.strategy, context.order_id && '#' + context.order_id].filter(
			Boolean
		)
	);
	const label = $derived(
		[m.diag_navigation(), name, scope.join(' ') || labels[current]()].filter(Boolean).join(': ')
	);
</script>

{#if $acc.token}
	<!-- per-row copies are plain groups: one landmark per row would bury the page's own -->
	<svelte:element
		this={compact ? 'div' : 'nav'}
		role={compact ? 'group' : undefined}
		class="flex min-w-0 flex-wrap items-center gap-x-3 gap-y-2 text-xs"
		aria-label={label}
	>
		{#if !compact}<span class="bb-subtle">{m.diag_navigation()}</span>{/if}
		{#each targets as target (target)}
			{#if target !== current}
				<a
					class="link link-primary -my-1 inline-flex min-h-[24px] min-w-[24px] items-center justify-center whitespace-nowrap"
					href={localizeHref(diagnosticHref(target, $acc, context))}>{labels[target]()}</a
				>
			{/if}
		{/each}
	</svelte:element>
	{#if !compact && (context.pair || context.order_id || context.start_ms || context.end_ms)}
		<p class="mt-1 flex min-w-0 flex-wrap items-center gap-x-1.5 gap-y-1 text-xs bb-muted">
			{#each scope as item, i (i)}
				<span class="badge badge-soft badge-sm h-auto max-w-full wrap-anywhere">{item}</span>
			{/each}
			{#if context.start_ms || context.end_ms}
				<span class="num">{fmtTime(context.start_ms, $displayTimezone)}</span>
				<Icon name="arrow-right" class="size-3 shrink-0" />
				<span class="num">{fmtTime(context.end_ms, $displayTimezone)}</span>
			{/if}
		</p>
	{/if}
{/if}
