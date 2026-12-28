<script lang="ts">
	import { onMount } from 'svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { EmptyState, Panel, Skeleton } from '$lib/ui';
	import { fmtNum, fmtPct } from '$lib/format';
	import Text from './Text.svelte';
	import { getScore } from './api';
	import { hasRates, type AdviceStatus, type ScoreReply } from './logic';
	import ReviewPanel from './ReviewPanel.svelte';

	let { refreshKey = 0, status }: { refreshKey?: number; status: AdviceStatus } = $props();
	let reply = $state.raw<ScoreReply>();
	let loading = $state(true);
	let error = $state('');
	let request = 0;

	async function load() {
		const current = ++request;
		loading = true;
		error = '';
		const rsp = await getScore({});
		if (current !== request) return;
		loading = false;
		if (rsp.code !== 200) error = rsp.msg || m.advice_load_failed();
		else reply = rsp as unknown as ScoreReply;
	}
	let seen = 0;
	$effect(() => {
		if (refreshKey !== seen) {
			seen = refreshKey;
			void load();
		}
	});
	onMount(() => void load());
	const groups = $derived((reply?.groups ?? []).filter((g) => !g.review));
	const reviewed = $derived((reply?.groups ?? []).filter((g) => g.review));
</script>

{#snippet diff(amount: number | null | undefined, rate: number | null | undefined)}
	<div>
		<div class="bb-subtle text-xs">{m.advice_profit_diff()}</div>
		{#if amount == null && rate == null}
			<div class="bb-muted">{m.advice_not_enough({ min: reply?.min_samples ?? 30 })}</div>
		{:else}
			<div class="text-sm font-semibold tabular-nums">
				{#if amount != null}{fmtNum(amount, { sign: true })}{/if}
				{#if rate != null}<span class="bb-muted font-normal"
						>{m.advice_mean_rate_diff({ value: fmtPct(rate) })}</span
					>{/if}
			</div>
		{/if}
	</div>
{/snippet}

{#snippet rateBlock(section: { hit_rate?: number | null; brier?: number | null; judged: number })}
	{#if hasRates(section)}
		<p class="tabular-nums">
			{m.advice_rates({
				hit: fmtPct(section.hit_rate, 1),
				brier: fmtNum(section.brier, { digits: 3 })
			})}
		</p>
	{:else}
		<p class="bb-muted">
			{m.advice_rates_missing({ judged: section.judged, min: reply?.min_samples ?? 30 })}
		</p>
	{/if}
{/snippet}

{#snippet count(label: string, value: number, hint: string)}
	<div>
		<dt class="font-semibold">{label}: <span class="tabular-nums">{value}</span></dt>
		<dd class="bb-muted text-xs">{hint}</dd>
	</div>
{/snippet}

<Panel title={m.advice_score_title()}>
	<div class="flex flex-col gap-3 text-[0.8125rem]">
		<p class="bb-muted">{m.advice_score_note()}</p>
		{#if error}
			<EmptyState tone="error" compact title={error} onretry={load} />
		{:else if loading && !reply}
			<Skeleton lines={4} />
		{:else if !groups.length}
			<EmptyState compact title={m.advice_score_empty()} />
		{:else}
			{#if reply?.truncated}<p role="status" class="text-warning">
					{m.advice_score_truncated()}
				</p>{/if}
			{#each groups as g (g.model + '\u0000' + g.prompt_id + '\u0000' + g.prompt_version)}
				<section class="flex flex-col gap-3 rounded border border-base-300 p-3">
					<h3 class="font-semibold break-all">
						<Text text={g.model || m.advice_unknown()} limit={80} />
						<span class="bb-muted font-normal"
							><Text
								text={`${g.prompt_id || m.advice_pushed()} ${g.prompt_version}`}
								limit={80}
							/></span
						>
					</h3>
					<p class="tabular-nums">
						{m.advice_counts({ decisions: g.decisions, entries: g.entries })}
					</p>
					{#if g.prompt_id === 'entry_proposal'}
						<!-- a proposed entry has no result without the answer to differ from -->
						<div class="flex flex-col gap-2 rounded bg-base-200 p-3">
							<p class="tabular-nums">
								{m.advice_propose_score({
									samples: g.followed.samples,
									wins: g.followed.wins,
									rate:
										g.followed.mean_profit_rate != null
											? fmtPct(g.followed.mean_profit_rate)
											: m.advice_not_enough({ min: reply?.min_samples ?? 0 })
								})}
							</p>
							{@render rateBlock(g.followed)}
						</div>
					{:else}
						<div class="grid gap-3 md:grid-cols-2">
							<div class="flex flex-col gap-2 rounded bg-base-200 p-3">
								<h4 class="font-semibold">{m.advice_enforced()}</h4>
								{@render diff(g.followed.profit_diff, g.followed.mean_profit_rate_diff)}
								<p class="tabular-nums">
									{m.advice_followed_counts({
										samples: g.followed.samples,
										judged: g.followed.judged,
										unchanged: g.followed.unchanged
									})}
								</p>
								{@render rateBlock(g.followed)}
							</div>
							<div class="flex flex-col gap-2 rounded border border-dashed border-base-300 p-3">
								<h4 class="font-semibold">{m.advice_if_enforced()}</h4>
								{@render diff(g.if_enforced.profit_diff, g.if_enforced.mean_profit_rate_diff)}
								<p class="tabular-nums">
									{m.advice_hypo_counts({
										samples: g.if_enforced.samples,
										block: g.if_enforced.would_block,
										scale: g.if_enforced.would_scale,
										unchanged: g.if_enforced.unchanged
									})}
								</p>
								{@render rateBlock(g.if_enforced)}
							</div>
						</div>
						<p class="bb-muted text-xs">{m.advice_unchanged_hint()}</p>
					{/if}
					<dl class="grid gap-2 sm:grid-cols-2">
						{@render count(m.advice_no_order(), g.no_order, m.advice_no_order_hint())}
						{@render count(m.advice_blocked(), g.blocked, m.advice_blocked_hint())}
						{@render count(m.advice_not_closed(), g.not_closed, m.advice_not_closed_hint())}
						{@render count(m.advice_unlinked(), g.unlinked, m.advice_unlinked_hint())}
						{@render count(
							m.advice_refused_after(),
							g.refused_after_gate,
							m.advice_refused_after_hint()
						)}
						{@render count(m.advice_pruned(), g.pruned, m.advice_pruned_hint())}
						{@render count(m.advice_unscored(), g.unscored, m.advice_unscored_hint())}
					</dl>
				</section>
			{/each}
		{/if}
	</div>
</Panel>

<ReviewPanel
	{status}
	groups={reviewed}
	coverage={reply?.coverage ?? []}
	min={reply?.min_samples ?? 30}
/>
