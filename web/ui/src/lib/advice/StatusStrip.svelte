<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { Notice, Panel, Tip } from '$lib/ui';
	import { fmtNum, fmtPct } from '$lib/format';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import Text from './Text.svelte';
	import { duration, postureState, timeLeft, type AdviceStatus } from './logic';
	import { usd } from './labels';
	import { costText, stateLabel } from './labels';
	import Failure from './Failure.svelte';

	let { status, now }: { status: AdviceStatus; now: number } = $props();
	const postures = $derived(status.postures ?? []);
	const limit = (v: number, text: (v: number) => string) => (v > 0 ? text(v) : m.advice_no_limit());
	const yesNo = (v: boolean) => (v ? m.advice_yes() : m.advice_no());
</script>

{#if status.mode === 'shadow'}
	<Notice tone="info" title={m.advice_shadow_title()}>{m.advice_shadow_note()}</Notice>
{:else if status.mode === 'paper'}
	<Notice tone="warn" title={m.advice_paper_title()}>{m.advice_paper_note()}</Notice>
{/if}
{#if status.failed}
	<Notice tone="error" title={m.advice_failed()}><Text text={status.failed} /></Notice>
{/if}
{#if status.breaker_reason}
	<Notice tone="warn" title={m.advice_breaker()}>
		<Text text={status.breaker_reason} />
		{#if status.breaker_until_ms}
			<div>{m.advice_until({ time: fmtTime(status.breaker_until_ms, $displayTimezone) })}</div>
		{/if}
	</Notice>
{/if}
{#if status.clock_lead_ms}
	<Notice tone="warn">{m.advice_clock_lead({ ms: status.clock_lead_ms })}</Notice>
{/if}

<Panel title={m.advice_status_title()}>
	<div class="flex flex-col gap-3 text-[0.8125rem]">
		<dl class="grid grid-cols-2 gap-x-6 gap-y-2 sm:grid-cols-4">
			<div>
				<dt class="bb-subtle text-xs">{m.advice_mode()}</dt>
				<dd class="font-semibold">{status.mode ?? 'off'}</dd>
			</div>
			<div>
				<dt class="bb-subtle text-xs">{m.advice_source()}</dt>
				<dd class="font-semibold">{status.posture_source ?? '-'}</dd>
			</div>
			{#if status.posture}
				{#if status.posture.source === 'builtin' && status.posture.every_ms}
					<div>
						<dt class="bb-subtle text-xs">{m.ux8_advice_every()}</dt>
						<dd class="tabular-nums">{duration(status.posture.every_ms)}</dd>
					</div>
				{/if}
				{#if status.posture.ttl_ms}
					<div>
						<dt class="bb-subtle text-xs">{m.ux8_advice_ttl_max()}</dt>
						<dd class="tabular-nums">{duration(status.posture.ttl_ms)}</dd>
					</div>
				{/if}
			{/if}
			<div>
				<dt class="bb-subtle text-xs">
					{m.advice_skipped()}<Tip text={m.ux7_advice_skipped_hint()} />
				</dt>
				<dd class="tabular-nums">{status.skipped_ticks}</dd>
			</div>
			<div>
				<dt class="bb-subtle text-xs">{m.advice_failures()}</dt>
				<dd class="tabular-nums">{status.failures}</dd>
			</div>
		</dl>
		{#if status.last_error}<Failure last error={status.last_error} />{/if}

		<div>
			<h3 class="mb-1 font-semibold">{m.advice_today()}</h3>
			<dl class="grid grid-cols-1 gap-x-6 gap-y-2 sm:grid-cols-3">
				{#each [[m.advice_calls(), status.usage.calls, status.shared_usage.calls, status.limits.calls_per_day, (v: number) => fmtNum( v, { digits: 0 } )], [m.advice_tokens(), status.usage.tokens, status.shared_usage.tokens, status.limits.tokens_per_day, (v: number) => fmtNum( v, { digits: 0 } )], [m.advice_cost(), status.usage.usd, status.shared_usage.usd, status.limits.usd_per_day, usd, costText(status.usage.usd, status.usage.estimated_usd), costText(status.shared_usage.usd, status.shared_usage.estimated_usd)]] as const as [label, own, shared, max, text, ownText, sharedText] (label)}
					<div>
						<dt class="bb-subtle text-xs">{label}</dt>
						<dd class="tabular-nums">
							{#if status.usage.known}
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
			<p class="bb-muted text-xs">{m.advice_shared_note()}</p>
		</div>

		<div>
			<h3 class="mb-1 font-semibold">{m.advice_postures()}</h3>
			{#if !postures.length}
				<p class="bb-muted">{m.advice_no_postures()}</p>
			{/if}
			<ul class="flex flex-col gap-2">
				{#each postures as p (p.policy + '\u0000' + p.instrument)}
					{@const state = postureState(p, now)}
					<li class="rounded border border-base-300 p-2">
						<div class="flex flex-wrap items-center gap-2">
							<span class="font-semibold break-all"><Text text={p.policy} limit={80} /></span>
							<span class="bb-muted break-all"><Text text={p.instrument} limit={80} /></span>
							<span class="badge badge-sm {state === 'active' ? 'badge-info' : 'badge-ghost'}"
								>{stateLabel(state)}</span
							>
							{#if state === 'active' && p.hypothetical}
								<span class="badge badge-sm badge-warning">{m.advice_not_enforced()}</span>
							{/if}
						</div>
						{#if p.bars && p.bars_wanted && p.bars < p.bars_wanted}
							<p class="bb-muted text-xs">
								{m.ux8_advice_bars({ bars: p.bars, wanted: p.bars_wanted })}
								{m.ux8_advice_bars_hint()}
							</p>
						{/if}
						{#if state === 'active'}
							<p class="tabular-nums">
								{m.advice_may_open({
									long: yesNo(p.allow_long),
									short: yesNo(p.allow_short),
									scale: fmtPct(p.scale, 0),
									left: timeLeft(p.expires_at_ms, now)
								})}
							</p>
							<p class="bb-muted text-xs">
								{m.advice_confidence()}
								{fmtPct(p.confidence, 0)}
								{#if p.model}· <Text text={p.model} limit={60} />{/if}
							</p>
							{#if p.reason}<p><Text text={p.reason} /></p>{/if}
						{:else if status.mode === 'paper'}
							<p class="bb-muted">{m.advice_nothing_new()}</p>
						{/if}
					</li>
				{/each}
			</ul>
		</div>
	</div>
</Panel>
