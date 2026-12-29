<script lang="ts">
	import { onMount, untrack } from 'svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { EmptyState, Panel, Skeleton } from '$lib/ui';
	import { fmtNum, fmtPct } from '$lib/format';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import Text from './Text.svelte';
	import Failure from './Failure.svelte';
	import { getDecision, listDecisions } from './api';
	import { effectOf, KINDS, STATUSES, type Decision } from './logic';
	import { actionLabel, effectLabel, kindLabel, statusLabel, usd } from './labels';

	// focus names one decision to show by itself; a new object asks again
	let { refreshKey = 0, focus }: { refreshKey?: number; focus?: { id: string } } = $props();
	let single = $state(false);
	let root = $state<HTMLElement>();
	let kind = $state('');
	let status = $state('');
	let instrument = $state('');
	let items = $state.raw<Decision[]>([]);
	let cursor = $state('');
	let loading = $state(true);
	let error = $state('');
	let open = $state('');
	let detail = $state.raw<Decision>();
	let detailError = $state('');
	let request = 0;

	async function load(more = false) {
		const current = ++request;
		loading = true;
		error = '';
		const query: Record<string, string | number> = { limit: 20 };
		if (kind) query.kind = kind;
		if (status) query.status = status;
		if (instrument.trim()) query.instrument = instrument.trim();
		if (more) query.cursor = cursor;
		const rsp = await listDecisions(query);
		if (current !== request) return;
		single = false;
		loading = false;
		if (rsp.code !== 200) {
			error = rsp.msg || m.advice_load_failed();
			return;
		}
		items = more ? [...items, ...(rsp.items ?? [])] : (rsp.items ?? []);
		cursor = rsp.next_cursor ?? '';
		if (!more) open = '';
	}
	async function show(id: string) {
		const current = ++request;
		loading = true;
		error = '';
		root?.scrollIntoView({ block: 'start' });
		const rsp = await getDecision(id);
		if (current !== request) return;
		loading = false;
		if (rsp.code !== 200) {
			error = rsp.msg || m.advice_load_failed();
			return;
		}
		single = true;
		items = rsp.items ?? [];
		cursor = '';
		detail = items[0];
		detailError = '';
		open = id;
	}
	$effect(() => {
		const id = focus?.id;
		if (id) untrack(() => void show(id));
	});
	let seen = 0;
	$effect(() => {
		if (refreshKey !== seen) {
			seen = refreshKey;
			void load();
		}
	});
	onMount(() => void load());

	async function toggle(id: string) {
		if (open === id) {
			open = '';
			return;
		}
		open = id;
		detail = undefined;
		detailError = '';
		const rsp = await getDecision(id);
		if (open !== id) return;
		if (rsp.code !== 200) detailError = rsp.msg || m.advice_load_failed();
		else detail = rsp.items?.[0];
	}
	const verdictText = (d: Decision) => {
		if (d.status !== 'ok') return '-';
		const v = d.verdict;
		if (d.kind === 'posture')
			return `${d.action ? actionLabel(d.action) : '-'} · ${fmtPct(v.ratio, 0)}`;
		return [d.action, v.ratio ? fmtPct(v.ratio, 0) : '', v.stop_price ? fmtNum(v.stop_price) : '']
			.filter(Boolean)
			.join(' · ');
	};
</script>

<div bind:this={root}>
	<Panel title={m.advice_stream_title()} hint={m.advice_stream_hint()} flush>
		{#snippet toolbar()}
			<form
				class="flex w-full flex-wrap items-center gap-2"
				onsubmit={(e) => {
					e.preventDefault();
					void load();
				}}
			>
				<select
					class="select select-sm w-auto"
					aria-label={m.advice_filter_kind()}
					bind:value={kind}
					onchange={() => load()}
				>
					<option value="">{m.advice_all_kinds()}</option>
					{#each KINDS as item (item)}<option value={item}>{kindLabel(item)}</option>{/each}
				</select>
				<select
					class="select select-sm w-auto"
					aria-label={m.advice_filter_status()}
					bind:value={status}
					onchange={() => load()}
				>
					<option value="">{m.advice_all_statuses()}</option>
					{#each STATUSES as item (item)}<option value={item}>{statusLabel(item)}</option>{/each}
				</select>
				<input
					class="input input-sm min-w-0 flex-1 sm:max-w-56"
					aria-label={m.advice_filter_instrument()}
					placeholder={m.advice_filter_instrument()}
					maxlength="128"
					bind:value={instrument}
				/>
				<button type="submit" class="btn btn-sm">{m.advice_apply()}</button>
			</form>
		{/snippet}

		{#if single}
			<p class="flex items-center gap-2 border-b border-base-300 px-3 py-2 text-xs" role="status">
				{m.ux8_stream_single()}
				<button type="button" class="btn btn-ghost btn-xs" onclick={() => load()}
					>{m.ux8_stream_all()}</button
				>
			</p>
		{/if}
		{#if error}
			<EmptyState tone="error" compact title={error} onretry={() => load()} />
		{:else if loading && !items.length}
			<div class="p-3"><Skeleton lines={4} /></div>
		{:else if !items.length}
			<EmptyState compact title={m.advice_stream_empty()} />
		{:else}
			<ul class="divide-y divide-base-300 text-[0.8125rem]">
				{#each items as d (d.id)}
					<li>
						<div class="flex flex-wrap items-center gap-x-3 gap-y-1 px-3 py-2">
							<button
								type="button"
								class="btn btn-ghost btn-xs"
								aria-expanded={open === d.id}
								aria-label={m.advice_details()}
								onclick={() => toggle(d.id)}>{open === d.id ? '▾' : '▸'}</button
							>
							<span class="tabular-nums">{fmtTime(d.asked_ms, $displayTimezone)}</span>
							<span class="badge badge-ghost badge-sm">{kindLabel(d.kind)}</span>
							<span class="break-all"><Text text={d.policy} limit={60} /></span>
							<span class="bb-muted break-all"><Text text={d.instrument} limit={60} /></span>
							<span>{verdictText(d)}</span>
							<span
								class="badge badge-sm {d.hypothetical ? 'badge-warning' : 'badge-outline'}"
								title={m.advice_effect_hint()}>{effectLabel(effectOf(d))}</span
							>
							<span class="badge badge-sm {d.status === 'ok' ? 'badge-ghost' : 'badge-error'}"
								>{statusLabel(d.status)}</span
							>
							{#if d.entry_counts}
								{@const counts = d.entry_counts}
								<span class="bb-muted tabular-nums">
									{#if counts.passed + counts.scaled + counts.blocked === 0}
										{m.ux8_advice_entries_none()}
									{:else if d.hypothetical}
										{m.ux8_advice_entries_hypo(counts)}
									{:else}
										{m.ux8_advice_entries(counts)}
									{/if}
								</span>
							{/if}
							<span class="bb-muted tabular-nums"
								>{fmtNum(d.latency_ms / 1000)} s · {d.cost_usd != null
									? usd(d.cost_usd)
									: d.estimated_cost_usd
										? m.ux8_cost_estimated({ usd: usd(d.estimated_cost_usd) })
										: m.advice_cost_unknown()}</span
							>
						</div>
						{#if d.reason || d.error}
							<div class="px-3 pb-2 pl-12">
								{#if d.reason}<Text text={d.reason} />{/if}
								{#if d.error}<div class="text-error"><Failure error={d.error} /></div>{/if}
							</div>
						{/if}
						{#if open === d.id}
							<div class="flex min-w-0 flex-col gap-2 px-3 pb-3 pl-3 sm:pl-12">
								{#if detailError}
									<p role="alert" class="text-error">{detailError}</p>
								{:else if !detail || detail.id !== d.id}
									<Skeleton lines={3} />
								{:else}
									<dl class="bb-dl">
										<dt>ID</dt>
										<dd class="font-mono text-xs break-all">{detail.id}</dd>
										<dt>{m.advice_model()}</dt>
										<dd><Text text={detail.model || '-'} limit={80} /></dd>
										<dt>{m.advice_prompt()}</dt>
										<dd>
											<Text text={`${detail.prompt_id || '-'} ${detail.prompt_version || ''}`} />
										</dd>
										<dt>{m.advice_confidence()}</dt>
										<dd>{fmtPct(detail.confidence, 0)}</dd>
										<dt>{m.advice_validity()}</dt>
										<dd class="tabular-nums">
											{detail.visible_at_ms
												? `${fmtTime(detail.visible_at_ms, $displayTimezone)} – ${fmtTime(detail.expires_at_ms, $displayTimezone)}`
												: '-'}
										</dd>
										{#if detail.source_ref}
											<dt>{m.advice_source_ref()}</dt>
											<dd><Text text={detail.source_ref} /></dd>
										{/if}
										{#if detail.order_id}
											<dt>{m.advice_order()}</dt>
											<dd><Text text={detail.order_id} limit={40} /></dd>
										{/if}
									</dl>
									<h4 class="font-semibold">{m.advice_validation()}</h4>
									<p>{statusLabel(detail.status)}</p>
									{#if detail.error}<Failure error={detail.error} />{/if}
									{#if detail.status === 'ok'}
										<pre
											class="rounded bg-base-200 p-2 text-xs break-all whitespace-pre-wrap">{JSON.stringify(
												detail.verdict
											)}</pre>
									{/if}
									{#if detail.detail}
										<h4 class="font-semibold">{m.advice_input()}</h4>
										<div><Text text={detail.detail.input_json} limit={600} block /></div>
										{#if detail.detail.input_truncated}<p class="bb-muted text-xs">
												{m.advice_truncated()}
											</p>{/if}
										<h4 class="font-semibold">{m.advice_response()}</h4>
										<div><Text text={detail.detail.response_text || '-'} limit={600} block /></div>
										{#if detail.detail.response_truncated}<p class="bb-muted text-xs">
												{m.advice_truncated()}
											</p>{/if}
									{/if}
								{/if}
							</div>
						{/if}
					</li>
				{/each}
			</ul>
		{/if}
		{#if cursor}
			<div class="border-t border-base-300 p-2 text-center">
				<button type="button" class="btn btn-sm" disabled={loading} onclick={() => load(true)}
					>{m.advice_load_more()}</button
				>
			</div>
		{/if}
	</Panel>
</div>
