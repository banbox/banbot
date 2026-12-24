<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { Notice, Panel } from '$lib/ui';
	import { fmtPct } from '$lib/format';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { getLocale, localizeHref } from '$lib/paraglide/runtime';
	import { rejectLabel } from '$lib/dash/reject-label';
	import Text from '$lib/advice/Text.svelte';
	import { coveredShare, type AdviceRun, type AdviceWarning } from './advice-report';

	let { run, warnings = [] }: { run: AdviceRun | null; warnings?: AdviceWarning[] } = $props();
	const share = $derived(run ? coveredShare(run) : null);
	const counters = $derived<[string, number][]>(
		run
			? [
					[m.advice_bt_hit(), run.entries.hit],
					[m.advice_bt_miss(), run.entries.miss],
					[m.advice_bt_gap(), run.entries.gap],
					[m.advice_effect_passed(), run.entries.passed],
					[m.advice_effect_reduced(), run.entries.scaled],
					[m.advice_bt_scaled_refused(), run.entries.scaled_refused],
					[m.advice_effect_blocked(), run.entries.blocked],
					[m.advice_bt_views(), run.views],
					[m.advice_bt_view_gaps(), run.view_gaps],
					[m.advice_bt_view_misses(), run.view_misses]
				]
			: []
	);
</script>

<Panel title={m.advice_bt_title()} hint={m.advice_bt_hint()}>
	<div class="flex flex-col gap-3 text-[0.8125rem]">
		{#each warnings as w (w.code)}
			<Notice tone={w.severity === 'low' ? 'info' : 'error'} title={w.code}>
				<Text text={getLocale() === 'zh-CN' ? w.messageZh || w.message : w.message} limit={600} />
			</Notice>
		{/each}
		{#if run}
			<dl class="bb-dl">
				<dt>{m.advice_bt_file()}</dt>
				<dd class="break-all">
					<Text text={run.file} /> <span class="bb-subtle font-mono text-xs">{run.file_hash}</span>
				</dd>
				<dt>{m.advice_bt_records()}</dt>
				<dd>{run.records}</dd>
				<dt>{m.advice_model()}</dt>
				<dd><Text text={run.models.join(', ') || '-'} /></dd>
				<dt>{m.advice_bt_on_miss()}</dt>
				<dd><Text text={run.on_miss} limit={20} /></dd>
				<dt>{m.advice_bt_coverage()}</dt>
				<dd class="tabular-nums">
					{fmtTime(run.recorded_ms[0], $displayTimezone)} – {fmtTime(
						run.recorded_ms[1],
						$displayTimezone
					)}
					{#if share != null}· {m.advice_bt_covered({ share: fmtPct(share, 1) })}{/if}
				</dd>
				{#if run.first_miss_ms}
					<dt>{m.advice_bt_first_miss()}</dt>
					<dd class="tabular-nums">{fmtTime(run.first_miss_ms, $displayTimezone)}</dd>
				{/if}
			</dl>
			<dl class="grid grid-cols-2 gap-x-6 gap-y-2 sm:grid-cols-5">
				{#each counters as [label, value] (label)}
					<div class="min-w-0">
						<dt class="bb-subtle text-xs">{label}</dt>
						<dd class="font-semibold tabular-nums">{value}</dd>
					</div>
				{/each}
			</dl>
			{#if Object.keys(run.entries.by_reason ?? {}).length}
				<ul>
					{#each Object.entries(run.entries.by_reason) as [code, n] (code)}
						<li>{rejectLabel(code)} <span class="bb-subtle">{code}</span>: {n}</li>
					{/each}
				</ul>
			{/if}
			<p class="bb-muted">
				{m.advice_bt_compare()}
				<a class="link link-primary" href={localizeHref('/backtest')}>{m.backtest_history()}</a>
			</p>
		{/if}
	</div>
</Panel>
