<script lang="ts">
	// Reviews of single orders: recorded and scored, never applied.
	import * as m from '$lib/paraglide/messages.js';
	import { fmtNum, fmtPct } from '$lib/format';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { Notice, Panel } from '$lib/ui';
	import Text from './Text.svelte';
	import { hasRates, type AdviceStatus, type ScoreGroup } from './logic';
	import { costText, skipLabel, usd } from './labels';
	import Failure from './Failure.svelte';

	let { status, groups, min }: { status: AdviceStatus; groups: ScoreGroup[]; min: number } =
		$props();
	const review = $derived(status.review);
	const whole = (v: number) => fmtNum(v, { digits: 0 });
	const limit = (v: number, text: (v: number) => string) => (v > 0 ? text(v) : m.advice_no_limit());
</script>

<Panel title={m.ux8_review_title()}>
	<div class="flex flex-col gap-3 text-[0.8125rem]">
		{#if !review}
			<p class="bb-muted">{m.ux8_review_off()}</p>
		{:else}
			<p>
				{m.ux8_review_on()}
				<span class="bb-muted"
					>{[
						review.entries ? m.ux8_review_entries() : '',
						review.positions ? m.ux8_review_positions() : ''
					]
						.filter(Boolean)
						.join(' · ')}</span
				>
			</p>
			{#if review.breaker_reason}
				<Notice tone="warn" title={m.advice_breaker()}>
					<Text text={review.breaker_reason} />
					{#if review.breaker_until_ms}
						<div>
							{m.advice_until({ time: fmtTime(review.breaker_until_ms, $displayTimezone) })}
						</div>
					{/if}
				</Notice>
			{/if}
			<dl class="grid grid-cols-1 gap-x-6 gap-y-2 sm:grid-cols-3">
				{#each [[m.advice_calls(), review.usage.calls, review.shared_usage.calls, review.limits.calls_per_day, whole], [m.advice_tokens(), review.usage.tokens, review.shared_usage.tokens, review.limits.tokens_per_day, whole], [m.advice_cost(), review.usage.usd, review.shared_usage.usd, review.limits.usd_per_day, usd, costText(review.usage.usd, review.usage.estimated_usd), costText(review.shared_usage.usd, review.shared_usage.estimated_usd)]] as const as [label, own, shared, max, text, ownText, sharedText] (label)}
					<div>
						<dt class="bb-subtle text-xs">{label}</dt>
						<dd class="tabular-nums">
							{#if review.usage.known}
								{m.advice_usage({
									own: ownText ?? text(own),
									shared: sharedText ?? text(shared),
									limit: limit(max, text)
								})}
							{:else}{m.advice_unknown()}{/if}
						</dd>
					</div>
				{/each}
			</dl>
			<p class="tabular-nums">{m.ux8_review_progress(review)}</p>
			{#if Object.keys(review.skipped ?? {}).length}
				<div>
					<h3 class="font-semibold">{m.ux8_review_skipped()}</h3>
					<ul class="flex flex-wrap gap-x-4 tabular-nums">
						{#each Object.entries(review.skipped) as [reason, count] (reason)}
							<li>{skipLabel(reason)}: {count}</li>
						{/each}
					</ul>
				</div>
			{/if}
			{#if review.last_error}<Failure last error={review.last_error} />{/if}
			{#if review.acts_today}
				<div>
					<h3 class="font-semibold">{m.ux8_review_today()}</h3>
					<ul class="flex flex-wrap gap-x-4 tabular-nums">
						<li>{m.ux8_review_act_passed()}: {review.acts_today.passed}</li>
						<li>{m.ux8_review_act_reduced()}: {review.acts_today.reduced}</li>
						<li>{m.ux8_review_act_blocked()}: {review.acts_today.blocked}</li>
						<li>{m.ux8_review_act_stop_moved()}: {review.acts_today.stop_moved}</li>
						<li>{m.ux8_review_act_exited()}: {review.acts_today.exited}</li>
					</ul>
				</div>
			{/if}
		{/if}

		<h3 class="font-semibold">{m.ux8_review_score()}</h3>
		<p class="bb-muted">{m.ux8_review_score_note({ min })}</p>
		{#if !groups.length}
			<p class="bb-muted">{m.ux8_review_score_empty()}</p>
		{/if}
		{#each groups as g (g.model + '\u0000' + g.prompt_id + '\u0000' + g.prompt_version)}
			{@const h = g.if_enforced}
			<section class="flex flex-col gap-1 rounded border border-dashed border-base-300 p-3">
				<h4 class="font-semibold break-all">
					<Text text={g.model || m.advice_unknown()} limit={80} />
					<span class="bb-muted font-normal"
						><Text text={`${g.prompt_id} ${g.prompt_version}`} limit={80} /></span
					>
				</h4>
				<p class="tabular-nums">
					{m.ux8_review_score_counts({
						decisions: g.decisions,
						entries: g.entries,
						samples: h.samples
					})}
				</p>
				<p class="tabular-nums">
					{m.ux8_review_score_would({
						block: h.would_block,
						scale: h.would_scale,
						tighten: g.review?.would_tighten ?? 0,
						reduce: g.review?.would_reduce ?? 0,
						exit: g.review?.would_exit ?? 0
					})}
				</p>
				{#if h.profit_diff != null || h.mean_profit_rate_diff != null}
					<p class="tabular-nums">
						<span class="bb-subtle">{m.advice_profit_diff()}</span>
						{#if h.profit_diff != null}{fmtNum(h.profit_diff, { sign: true })}{/if}
						{#if h.mean_profit_rate_diff != null}
							{m.advice_mean_rate_diff({ value: fmtPct(h.mean_profit_rate_diff) })}{/if}
					</p>
				{/if}
				{#if hasRates(h)}
					<p class="tabular-nums">
						{m.advice_rates({
							hit: fmtPct(h.hit_rate, 1),
							brier: fmtNum(h.brier, { digits: 3 })
						})}
					</p>
				{/if}
				<p class="bb-muted text-xs tabular-nums">
					{m.advice_unlinked()}: {g.unlinked} · {m.advice_not_closed()}: {g.not_closed} ·
					{m.advice_refused_after()}: {g.refused_after_gate} · {m.advice_unscored()}: {g.unscored}
				</p>
			</section>
		{/each}
	</div>
</Panel>
