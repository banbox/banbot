<script lang="ts">
	// Reviews of single orders: recorded and scored; with ai_advice.review.apply they also lower the risk of paper orders.
	import * as m from '$lib/paraglide/messages.js';
	import { fmtNum, fmtPct } from '$lib/format';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { Notice, Panel } from '$lib/ui';
	import Text from './Text.svelte';
	import { hasRates, type AdviceStatus, type ReviewCoverage, type ScoreGroup } from './logic';
	import {
		appliedLabel,
		costText,
		droppedLabel,
		kindLabel,
		skipLabel,
		triggerLabel,
		usd
	} from './labels';
	import Failure from './Failure.svelte';

	let {
		status,
		groups,
		min,
		coverage = []
	}: {
		status: AdviceStatus;
		groups: ScoreGroup[];
		min: number;
		coverage?: ReviewCoverage[];
	} = $props();
	const review = $derived(status.review);
	const whole = (v: number) => fmtNum(v, { digits: 0 });
	const limit = (v: number, text: (v: number) => string) => (v > 0 ? text(v) : m.advice_no_limit());
</script>

<Panel title={review?.apply === 'paper' ? m.ux20_review_title_applying() : m.ux8_review_title()}>
	<div class="flex flex-col gap-3 text-[0.8125rem]">
		{#if !review}
			<p class="bb-muted">{m.ux8_review_off()}</p>
		{:else if review.unavailable}
			<Notice tone="error" title={m.ux14_review_unavailable()}>
				<Text text={review.unavailable} />
			</Notice>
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
			{#if review.apply}
				<Notice tone={review.apply === 'paper' ? 'warn' : 'info'}>
					{review.apply === 'paper' ? m.ux20_review_apply_paper() : m.ux20_review_apply_shadow()}
				</Notice>
				<div>
					<h3 class="font-semibold">
						{review.apply === 'paper' ? m.ux20_review_applied() : m.ux20_review_would_apply()}
					</h3>
					<ul class="flex flex-wrap gap-x-4 tabular-nums">
						{#each Object.entries(review.applied ?? {}) as [name, count] (name)}
							<li>{appliedLabel(name)}: {count}</li>
						{:else}
							<li class="bb-muted">{m.ux20_review_none_applied()}</li>
						{/each}
					</ul>
				</div>
				{#if Object.keys(review.dropped ?? {}).length}
					<div>
						<h3 class="font-semibold">{m.ux20_review_dropped()}</h3>
						<ul class="flex flex-wrap gap-x-4 tabular-nums">
							{#each Object.entries(review.dropped ?? {}) as [reason, count] (reason)}
								<li>{droppedLabel(reason)}: {count}</li>
							{/each}
						</ul>
					</div>
				{/if}
			{/if}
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
							{:else}{m.ux14_review_usage_unknown({ limit: limit(max, text) })}{/if}
						</dd>
					</div>
				{/each}
			</dl>
			{#if !(review.limits.usd_per_day > 0)}
				<p class="bb-muted text-xs">{m.ux14_review_no_usd_limit()}</p>
			{/if}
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

		{#if coverage.length}
			<div class="flex flex-col gap-1">
				<h3 class="font-semibold">{m.ux14_coverage_title()}</h3>
				<p class="bb-muted text-xs">{m.ux14_coverage_hint()}</p>
				<div class="bb-table-scroll">
					<table class="table table-xs">
						<thead>
							<tr>
								<th>{m.advice_filter_kind()}</th>
								<th>{m.ux14_coverage_asked()}</th>
								<th>{m.ux14_coverage_answered()}</th>
								<th>{m.ux14_coverage_timeout()}</th>
								<th>{m.ux14_coverage_failed()}</th>
								<th>{m.ux14_coverage_skipped()}</th>
							</tr>
						</thead>
						<tbody class="tabular-nums">
							{#each coverage as c (c.kind)}
								{@const skipped = Object.entries(c.skipped ?? {})}
								<tr data-kind={c.kind}>
									<th scope="row">{kindLabel(c.kind)}</th>
									<td>{c.asked}</td>
									<td>{c.answered}</td>
									<td>{c.timeout}</td>
									<td>{c.failed}</td>
									<td>
										{skipped.reduce((sum, [, n]) => sum + n, 0)}
										{#each skipped as [reason, n] (reason)}
											<div class="bb-muted">{skipLabel(reason)}: {n}</div>
										{/each}
									</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
			</div>
		{/if}

		<h3 class="font-semibold">{m.ux8_review_score()}</h3>
		<p class="bb-muted">
			{review?.apply === 'paper'
				? m.ux20_review_score_note_apply({ min })
				: m.ux14_review_score_note({ min })}
		</p>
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
				{#if g.prompt_id === 'exit_review'}
					<!-- one trigger's samples are not the other's: the group has counts only -->
					{#if g.review?.repeated}
						<p class="bb-muted tabular-nums">{m.ux14_repeated({ count: g.review.repeated })}</p>
					{/if}
					{#each g.review?.triggers ?? [] as t (t.trigger)}
						<div class="flex flex-col gap-1 rounded bg-base-200 p-2" data-trigger={t.trigger}>
							<h5 class="font-semibold">{triggerLabel(t.trigger)}</h5>
							<p class="tabular-nums">
								{m.ux14_trigger_counts({ samples: t.samples, judged: t.judged })}
							</p>
							<p class="tabular-nums">
								<span class="bb-subtle">{m.ux14_trigger_diff()}</span>
								{t.mean_profit_rate_diff != null
									? fmtPct(t.mean_profit_rate_diff)
									: m.advice_not_enough({ min })}
							</p>
							<p class="tabular-nums">
								{hasRates(t)
									? m.advice_rates({
											hit: fmtPct(t.hit_rate, 1),
											brier: fmtNum(t.brier, { digits: 3 })
										})
									: m.advice_rates_missing({ judged: t.judged, min })}
							</p>
							{#if t.buckets?.length}
								<ul class="bb-muted text-xs tabular-nums">
									{#each t.buckets as b (b.low)}
										<li>
											{m.ux14_bucket({
												low: fmtPct(b.low, 0),
												high: fmtPct(b.high, 0),
												count: b.count,
												hit: fmtPct(b.hit_rate, 0),
												confidence: fmtPct(b.mean_confidence, 0)
											})}
										</li>
									{/each}
								</ul>
							{/if}
						</div>
					{:else}
						<p class="bb-muted">{m.ux14_trigger_none()}</p>
					{/each}
				{:else}
					{#if g.review}
						<p class="tabular-nums">
							{m.ux14_fill_counts({ before: g.review.before_fill, after: g.review.after_fill })}
						</p>
					{/if}
					<p class="tabular-nums">
						<span class="bb-subtle">{m.advice_profit_diff()}</span>
						{#if h.profit_diff == null && h.mean_profit_rate_diff == null}
							{m.advice_not_enough({ min })}
						{/if}
						{#if h.profit_diff != null}{fmtNum(h.profit_diff, { sign: true })}{/if}
						{#if h.mean_profit_rate_diff != null}
							{m.advice_mean_rate_diff({ value: fmtPct(h.mean_profit_rate_diff) })}{/if}
					</p>
					<p class="tabular-nums">
						{hasRates(h)
							? m.advice_rates({
									hit: fmtPct(h.hit_rate, 1),
									brier: fmtNum(h.brier, { digits: 3 })
								})
							: m.advice_rates_missing({ judged: h.judged, min })}
					</p>
				{/if}
				{#if g.review?.applied || g.review?.altered}
					<p class="tabular-nums">
						{m.ux20_score_applied({ applied: g.review.applied, altered: g.review.altered })}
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
