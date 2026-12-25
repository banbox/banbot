<script lang="ts">
	import { untrack } from 'svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { getAccApi } from '$lib/netio';
	import { acc } from './store';
	import { site } from '$lib/stores/site';
	import { rejectCodes } from './account-snapshot';
	import { rejectLabel } from './reject-label';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { Panel, SideTag } from '$lib/ui';

	// GET /api/bot/refused_entries of the selected account; the list lives in the bot's memory.
	type Row = {
		time_ms: number;
		pair: string;
		strategy: string;
		timeframe?: string;
		side: string;
		tag?: string;
		code: string;
		detail?: string;
		advice_record_id?: string;
	};

	let rows = $state.raw<Row[]>([]);
	let cursor = $state('');
	let sinceMs = $state(0);
	let capacity = $state(0);
	let dropped = $state(0);
	let failed = $state(false);
	let loading = $state(false);
	let code = $state('');
	let pair = $state('');
	let strategy = $state('');
	let seq = 0;

	const ready = $derived($site.apiReady && !!$acc.account);
	const account = $derived(`${$acc.url}|${$acc.account}|${$acc.token}`);
	$effect(() => {
		if (!ready) return;
		void account;
		untrack(() => void load(false));
	});

	async function load(more: boolean) {
		const request = ++seq;
		loading = true;
		if (!more) rows = [];
		const rsp = await getAccApi('/refused_entries', {
			code: code || undefined,
			pair: pair.trim() || undefined,
			strategy: strategy.trim() || undefined,
			cursor: more ? cursor : undefined
		});
		if (request !== seq) return;
		loading = false;
		failed = rsp.code !== 200;
		if (failed) return;
		rows = [...(more ? rows : []), ...(rsp.items ?? [])];
		cursor = rsp.next_cursor ?? '';
		sinceMs = rsp.since_ms ?? 0;
		capacity = rsp.capacity ?? 0;
		dropped = rsp.dropped ?? 0;
	}
</script>

<Panel title={m.ux24_refused_title()} hint={m.ux24_refused_hint()} flush>
	{#snippet toolbar()}
		<form
			class="bb-toolbar"
			aria-label={m.ux24_refused_title()}
			onsubmit={(event) => {
				event.preventDefault();
				void load(false);
			}}
		>
			<select
				class="select select-sm w-48"
				aria-label={m.mm_reject_code()}
				bind:value={code}
				onchange={() => void load(false)}
			>
				<option value="">{m.ux24_refused_all_codes()}</option>
				{#each rejectCodes as item (item)}
					<option value={item}>{rejectLabel(item)}</option>
				{/each}
			</select>
			<input
				class="input input-sm w-36"
				aria-label={m.symbol()}
				placeholder={m.symbol()}
				bind:value={pair}
			/>
			<input
				class="input input-sm w-36"
				aria-label={m.strategy()}
				placeholder={m.strategy()}
				bind:value={strategy}
			/>
			<button class="btn btn-sm" disabled={loading}>{m.refresh()}</button>
		</form>
	{/snippet}
	<div class="flex flex-col gap-2 p-3 text-[0.8125rem]">
		{#if failed}
			<p class="text-error" role="alert">{m.ui_load_failed()}</p>
		{:else if !rows.length}
			<p class="bb-muted">{loading ? m.loading() : m.ux24_refused_none()}</p>
		{:else}
			<ul class="divide-y divide-base-300">
				{#each rows as row, i (i)}
					<li class="flex flex-wrap items-center gap-x-3 gap-y-1 py-1.5">
						<span class="tabular-nums">{fmtTime(row.time_ms, $displayTimezone)}</span>
						<span class="font-semibold break-all">{row.pair}</span>
						<SideTag compact side={row.side === 'short' ? 'short' : 'long'} />
						<span class="bb-muted break-all"
							>{row.strategy}{row.timeframe ? ` · ${row.timeframe}` : ''}{row.tag
								? ` · ${row.tag}`
								: ''}</span
						>
						<span>{rejectLabel(row.code)} <code class="bb-subtle text-xs">{row.code}</code></span>
						{#if row.detail}<span class="bb-muted break-all">{row.detail}</span>{/if}
						{#if row.advice_record_id}
							<a class="link link-primary text-xs break-all" href={localizeHref('/dash/advice')}
								>{m.ux24_refused_advice({ id: row.advice_record_id })}</a
							>
						{/if}
					</li>
				{/each}
			</ul>
			{#if cursor}
				<button class="btn btn-sm self-start" disabled={loading} onclick={() => void load(true)}
					>{m.ux24_refused_more()}</button
				>
			{/if}
		{/if}
		{#if sinceMs}
			<p class="bb-muted text-xs">
				{m.ux24_refused_since({ time: fmtTime(sinceMs, $displayTimezone), capacity })}
			</p>
		{/if}
		{#if dropped}<p class="text-warning text-xs">
				{m.ux24_refused_dropped({ count: dropped })}
			</p>{/if}
	</div>
</Panel>
