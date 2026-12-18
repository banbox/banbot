<script lang="ts">
	import { getApi } from '$lib/netio';
	import * as m from '../../../../lib/paraglide/messages.js';
	import Icon from '$lib/Icon.svelte';
	import { Panel, EmptyState } from '$lib/ui';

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
		alignment: {
			mode: string;
			fill: string;
			max_wait_ms: number;
			live_wait_ms: number;
			ohlc: boolean;
		};
		warmup: {
			requested_bars: number;
			lookback_bars: number;
			max_window_bars: number;
			source_bars: number;
		};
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
		const query =
			mode === 'expression'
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
		if (response.code === 200 && ['compiled', 'bound'].includes(response.status)) {
			result = response as unknown as typeof result;
		} else {
			error = response.msg || m.u4_derived_error();
		}
	}
</script>

<svelte:head><title>{m.u4_derived_title()} | BanBot</title></svelte:head>

{#snippet fact(label: string, value: string | number | undefined, unit?: string)}
	<dt>{label}</dt>
	<dd class="font-medium">
		{typeof value === 'number' ? value.toLocaleString() : (value ?? '-')}{#if unit && value != null}
			{unit}{/if}
	</dd>
{/snippet}

<div class="grid min-w-0 items-start gap-4 lg:grid-cols-[minmax(0,26rem)_minmax(0,1fr)]">
	<Panel title={m.u4_derived_inspect()}>
		<form onsubmit={inspect}>
			<fieldset class="flex min-w-0 flex-col gap-3" disabled={pending}>
				<div class="flex flex-wrap gap-x-4 gap-y-2 text-sm">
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
					<label class="flex flex-col gap-1 text-sm">
						<span class="bb-muted">{m.u4_derived_expression()}</span>
						<textarea
							class="textarea w-full font-mono text-[0.8125rem]"
							bind:value={expression}
							required
							rows="3"
							placeholder="BTC/USDT - ETH/USDT"
						></textarea>
					</label>
				{:else}
					<label class="flex flex-col gap-1 text-sm">
						<span class="bb-muted">{m.u4_derived_spec()}</span>
						<textarea
							class="textarea w-full font-mono text-[0.8125rem]"
							bind:value={spec}
							required
							rows="7"
							placeholder={'{"timeframe":"1h","outputs":[{"name":"value","expr":"BTC-ETH"}]}'}
						></textarea>
					</label>
				{/if}
				<div class="grid gap-x-4 gap-y-3 sm:grid-cols-2">
					{#if mode === 'expression'}
						<label class="flex flex-col gap-1 text-sm">
							<span class="bb-muted">{m.timeframe()}</span>
							<input class="input input-sm w-full" bind:value={timeframe} required />
						</label>
					{/if}
					<label class="flex flex-col gap-1 text-sm">
						<span class="bb-muted">{m.u4_derived_job_symbol()}</span>
						<input class="input input-sm w-full" bind:value={jobSymbol} />
					</label>
					<label class="flex flex-col gap-1 text-sm">
						<span class="bb-muted">{m.u4_derived_requested()}</span>
						<input
							class="input input-sm w-full"
							type="number"
							min="0"
							step="1"
							bind:value={warmup}
							placeholder="0"
						/>
					</label>
				</div>
				<div class="flex justify-end">
					<button type="submit" class="btn btn-primary btn-sm">
						{#if pending}<span class="loading loading-spinner loading-xs"
							></span>{/if}{m.u4_derived_inspect()}
					</button>
				</div>
			</fieldset>
		</form>
	</Panel>

	{#if pending}
		<Panel>
			<p role="status" class="bb-muted flex items-center gap-2 text-sm">
				<span class="loading loading-spinner loading-xs"></span>{m.loading()}
			</p>
		</Panel>
	{:else if error}
		<Panel>
			<div role="alert" class="flex items-start gap-2 text-sm text-error">
				<Icon name="alert" class="mt-0.5 size-4 shrink-0" />
				<p class="min-w-0 wrap-anywhere whitespace-pre-wrap">{error}</p>
			</div>
		</Panel>
	{:else if result}
		<section class="bb-panel">
			<div class="bb-panel-head">
				<h2 class="bb-panel-title">
					{result.status === 'bound' ? m.u4_derived_bound() : m.u4_derived_compiled()}
				</h2>
				<span
					class="badge badge-sm badge-soft {result.status === 'bound'
						? 'badge-success'
						: 'badge-info'}">{result.timeframe}</span
				>
			</div>
			<div class="bb-panel-body space-y-4">
				{#if result.binding_error}
					<p role="status" class="flex items-start gap-2 text-sm text-warning">
						<Icon name="alert" class="mt-0.5 size-4 shrink-0" />
						<span class="min-w-0 wrap-anywhere text-base-content"
							>{m.u4_derived_binding_issue()} {result.binding_error}</span
						>
					</p>
				{/if}
				<dl class="bb-dl">
					{@render fact(m.timeframe(), result.timeframe)}
					{@render fact(
						m.u4_derived_declaration(),
						`${result.declaration_sid} · ${result.declaration_id}`
					)}
					{#if result.stream_id}
						{@render fact(m.u4_derived_stream(), `${result.stream_sid} · ${result.stream_id}`)}
					{/if}
				</dl>
				<section class="space-y-2 border-t border-base-300 pt-3">
					<h3 class="text-sm font-semibold">{m.u4_derived_legs()}</h3>
					{#if result.source_legs?.length}
						<ul class="divide-y divide-base-300 text-[0.8125rem]">
							{#each result.source_legs as leg, index (index)}
								<li class="grid min-w-0 gap-1 py-2 sm:grid-cols-2">
									<div class="wrap-anywhere">
										<strong>{leg.symbol}</strong>
										<span class="bb-muted">
											{[leg.source, leg.exchange, leg.market, leg.sid].filter(Boolean).join(' · ')}
										</span>
									</div>
									<span class="wrap-anywhere font-mono text-xs">{leg.fields.join(', ')}</span>
								</li>
							{/each}
						</ul>
					{:else}
						<p class="bb-muted text-sm">{m.u4_derived_no_legs()}</p>
					{/if}
				</section>
				<div class="grid gap-5 border-t border-base-300 pt-3 sm:grid-cols-2">
					<section class="space-y-2">
						<h3 class="text-sm font-semibold">{m.u4_derived_alignment()}</h3>
						<dl class="bb-dl">
							{@render fact(
								m.u4_derived_mode(),
								result.alignment.mode === 'closed_bar_timestamp'
									? m.u4_derived_closed_bar()
									: result.alignment.mode
							)}
							{@render fact(m.u4_derived_fill(), result.alignment.fill)}
							{@render fact(m.u4_derived_max_wait(), result.alignment.max_wait_ms, 'ms')}
							{@render fact(m.u4_derived_live_wait(), result.alignment.live_wait_ms, 'ms')}
							{@render fact('OHLC', result.alignment.ohlc ? m.yes() : m.no())}
						</dl>
					</section>
					<section class="space-y-2">
						<h3 class="text-sm font-semibold">{m.u4_derived_warmup()}</h3>
						<dl class="bb-dl">
							{@render fact(m.u4_derived_requested(), result.warmup.requested_bars)}
							{@render fact(m.u4_derived_lookback(), result.warmup.lookback_bars)}
							{@render fact(m.u4_derived_max_window(), result.warmup.max_window_bars)}
							{@render fact(m.u4_derived_source_bars(), result.warmup.source_bars)}
						</dl>
					</section>
				</div>
			</div>
		</section>
	{:else}
		<Panel>
			<EmptyState icon="pulse" title={m.dr_derived_idle()} description={m.dr_derived_idle_desc()} />
		</Panel>
	{/if}
</div>
