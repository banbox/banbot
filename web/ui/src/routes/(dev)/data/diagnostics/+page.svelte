<script lang="ts">
	import { getApi } from '$lib/netio';
	import * as m from '../../../../lib/paraglide/messages.js';
	import { getLocale } from '$lib/paraglide/runtime';

	type Preview = {
		status: 'compiled' | 'bound';
		timeframe: string;
		declaration_id: string;
		declaration_sid: number;
		stream_id?: string;
		stream_sid?: number;
		source_legs?: {
			source: string;
			symbol: string;
			exchange?: string;
			market?: string;
			sid?: number;
			fields: string[];
		}[];
		alignment: { mode: string; fill: string; max_wait_ms: number; live_wait_ms: number; ohlc: boolean };
		warmup: { requested_bars: number; lookback_bars: number; max_window_bars: number; source_bars: number };
		binding_error?: string;
	};

	let mode = $state<'expression' | 'spec'>('expression');
	let expression = $state('');
	let timeframe = $state('1h');
	let spec = $state('');
	let jobSymbol = $state('');
	let warmup = $state<number>();
	let pending = $state(false);
	let error = $state('');
	let result = $state<Preview>();

	async function inspect(event: SubmitEvent) {
		event.preventDefault();
		const query = mode === 'expression'
			? { expression: expression.trim(), timeframe: timeframe.trim() }
			: { spec: spec.trim() };
		error = '';
		result = undefined;
		pending = true;
		const response = await getApi('/dev/data_derived_diagnostics', {
			...query,
			...(jobSymbol.trim() && { job_symbol: jobSymbol.trim() }),
			...(warmup != null && { warmup_bars: warmup })
		});
		pending = false;
		if (response.code === 200 && ['compiled', 'bound'].includes(response.data?.status)) {
			result = response.data;
		} else {
			error = response.msg || m.u4_derived_error();
		}
	}
</script>

<svelte:head><title>{m.u4_derived_title()} | BanBot</title></svelte:head>

<header class="flex flex-wrap items-baseline justify-between gap-2">
	<h1 class="text-xl font-semibold">{m.u4_derived_title()}</h1>
	<a class="link link-primary text-sm" href="https://docs.banbot.site/{getLocale()}/guide/custom_data#{getLocale() === 'zh-CN' ? '派生序列' : 'derived-series'}">
		{m.u4_diagnostics_cli()}
	</a>
</header>
<p class="max-w-3xl text-sm text-base-content/75">{m.u4_derived_go()}</p>

<form class="space-y-4 border-b border-base-300 pb-5" onsubmit={inspect}>
	<fieldset class="space-y-3" disabled={pending}>
		<div class="flex flex-wrap gap-x-4 gap-y-2">
			<label class="flex items-center gap-2">
				<input class="radio radio-sm" type="radio" bind:group={mode} value="expression" />
				{m.u4_derived_expression()}
			</label>
			<label class="flex items-center gap-2">
				<input class="radio radio-sm" type="radio" bind:group={mode} value="spec" />
				{m.u4_derived_spec()}
			</label>
		</div>
		{#if mode === 'expression'}
			<label class="grid gap-1 text-sm">
				{m.u4_derived_expression()}
				<textarea class="textarea w-full font-mono" bind:value={expression} required rows="2"></textarea>
			</label>
		{:else}
			<label class="grid gap-1 text-sm">
				{m.u4_derived_spec()}
				<textarea class="textarea w-full font-mono" bind:value={spec} required rows="5"
					placeholder={'{"timeframe":"1h","outputs":[{"name":"value","expr":"BTC-ETH"}]}'}
				></textarea>
			</label>
		{/if}
		<div class="grid gap-3 sm:grid-cols-3">
			{#if mode === 'expression'}
				<label class="grid gap-1 text-sm">
					{m.timeframe()}
					<input class="input input-sm w-full" bind:value={timeframe} required />
				</label>
			{/if}
			<label class="grid gap-1 text-sm">
				{m.u4_derived_job_symbol()}
				<input class="input input-sm w-full" bind:value={jobSymbol} />
			</label>
			<label class="grid gap-1 text-sm">
				{m.u4_derived_requested()}
				<input class="input input-sm w-full" type="number" min="0" step="1" bind:value={warmup} placeholder="0" />
			</label>
		</div>
		<button type="submit" class="btn btn-primary btn-sm">{m.u4_derived_inspect()}</button>
	</fieldset>
</form>

{#snippet fact(label: string, value: string | number | undefined)}
	<div class="min-w-0">
		<dt class="text-base-content/75">{label}</dt>
		<dd class="mt-0.5 wrap-anywhere font-medium">{value ?? '—'}</dd>
	</div>
{/snippet}

{#if pending}
	<p role="status" class="text-sm">{m.loading()}</p>
{:else if error}
	<p role="alert" class="wrap-anywhere text-sm text-error">{error}</p>
{:else if result}
	<div class="space-y-5">
		<h2 class="text-lg font-semibold">
			{result.status === 'bound' ? m.u4_derived_bound() : m.u4_derived_compiled()}
		</h2>
		{#if result.binding_error}
			<p role="status" class="wrap-anywhere text-sm text-warning-content bg-warning/20 p-2">
				{m.u4_derived_binding_issue()} {result.binding_error}
			</p>
		{/if}
		<dl class="grid gap-3 text-sm sm:grid-cols-2">
			{@render fact(m.timeframe(), result.timeframe)}
			{@render fact(m.u4_derived_declaration(), `${result.declaration_sid} · ${result.declaration_id}`)}
			{#if result.stream_id}
				{@render fact(m.u4_derived_stream(), `${result.stream_sid} · ${result.stream_id}`)}
			{/if}
		</dl>
		<section class="space-y-2 border-t border-base-300 pt-3">
			<h3 class="font-semibold">{m.u4_derived_legs()}</h3>
			{#if result.source_legs?.length}
				<ul class="divide-y divide-base-300">
					{#each result.source_legs as leg, index (index)}
						<li class="grid min-w-0 gap-1 py-2 text-sm sm:grid-cols-2">
							<div class="wrap-anywhere">
								<strong>{leg.symbol}</strong>
								<span class="text-base-content/75">
									{[leg.source, leg.exchange, leg.market, leg.sid].filter(Boolean).join(' · ')}
								</span>
							</div>
							<span class="wrap-anywhere font-mono">{leg.fields.join(', ')}</span>
						</li>
					{/each}
				</ul>
			{:else}
				<p class="text-sm">{m.u4_derived_no_legs()}</p>
			{/if}
		</section>
		<div class="grid gap-5 border-t border-base-300 pt-3 sm:grid-cols-2">
			<section class="space-y-2">
				<h3 class="font-semibold">{m.u4_derived_alignment()}</h3>
				<dl class="grid grid-cols-2 gap-3 text-sm">
					{@render fact(m.u4_derived_alignment(), result.alignment.mode === 'closed_bar_timestamp' ? m.u4_derived_closed_bar() : result.alignment.mode)}
					{@render fact(m.u4_derived_fill(), result.alignment.fill)}
					{@render fact(m.u4_derived_max_wait(), result.alignment.max_wait_ms)}
					{@render fact(m.u4_derived_live_wait(), result.alignment.live_wait_ms)}
					{@render fact('OHLC', result.alignment.ohlc ? m.yes() : m.no())}
				</dl>
			</section>
			<section class="space-y-2">
				<h3 class="font-semibold">{m.u4_derived_warmup()}</h3>
				<dl class="grid grid-cols-2 gap-3 text-sm">
					{@render fact(m.u4_derived_requested(), result.warmup.requested_bars)}
					{@render fact(m.u4_derived_lookback(), result.warmup.lookback_bars)}
					{@render fact(m.u4_derived_max_window(), result.warmup.max_window_bars)}
					{@render fact(m.u4_derived_source_bars(), result.warmup.source_bars)}
				</dl>
			</section>
		</div>
	</div>
{/if}
