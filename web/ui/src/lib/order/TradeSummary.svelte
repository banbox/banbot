<script lang="ts">
	import { fmtDateStr } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import * as m from '$lib/paraglide/messages';
	import Icon from '$lib/Icon.svelte';
	import { onMount } from 'svelte';
	import { fmtNum } from '$lib/format';

	interface Summary {
		drawdowns: { peak_ms: number; trough_ms: number; recovery_ms: number; depth: number }[] | null;
		holding_duration: { from_ms: number; to_ms: number; count: number }[];
		fx_unavailable?: string[];
	}
	let {
		request,
		auto = false
	}: {
		/** 挂载后自动加载一次（默认需手动点击） */
		auto?: boolean;
		// A bare summary (live) or one wrapped in `data` (backtest reports).
		request: () => Promise<{ code: number; msg?: string; data?: Summary } & Partial<Summary>>;
	} = $props();
	let data = $state.raw<Summary>();
	let loading = $state(false);
	let error = $state('');

	async function load() {
		loading = true;
		error = '';
		data = undefined;
		try {
			const result = await request();
			const summary = result.data ?? (result.holding_duration ? (result as Summary) : undefined);
			if (result.code !== 200 || !summary) {
				error = result.msg || m.order_diagnostics_unavailable();
			} else {
				data = summary;
			}
		} catch {
			error = m.order_diagnostics_unavailable();
		} finally {
			loading = false;
		}
	}

	onMount(() => {
		if (auto) void load();
	});

	function date(ms: number, tz: string) {
		return ms ? fmtDateStr(ms, 'YYYY-MM-DD HH:mm:ss', tz) : '-';
	}

	function duration(ms: number) {
		if (ms < 60_000) return `${Math.floor(ms / 1000)}s`;
		const minutes = Math.floor(ms / 60_000);
		const days = Math.floor(minutes / 1440);
		const hours = Math.floor((minutes % 1440) / 60);
		return [days && `${days}d`, hours && `${hours}h`, minutes % 60 && `${minutes % 60}m`]
			.filter(Boolean)
			.join(' ');
	}
</script>

<div>
	<button class="btn btn-sm" type="button" disabled={loading} onclick={load}>
		{#if loading}<span class="loading loading-spinner loading-xs" aria-hidden="true"
			></span>{:else}<Icon name={auto ? 'refresh' : 'chart-bar'} class="size-4" />{/if}
		{loading ? m.loading() : auto ? m.refresh() : m.order_diagnostics()}
	</button>
	{#if error}<p class="mt-2 text-xs text-error" role="alert">{error}</p>{/if}
	{#if data}
		<div class="mt-3 grid gap-x-6 gap-y-3 lg:grid-cols-[1fr_auto]">
			<div class="min-w-0 overflow-x-auto">
				<h3 class="mb-1 text-sm font-semibold">{m.order_drawdown_top()}</h3>
				{#if data.drawdowns?.length}
					<table class="table table-xs">
						<thead
							><tr
								><th>{m.order_drawdown_peak()}</th><th>{m.order_drawdown_trough()}</th>
								<th class="num">{m.order_drawdown_depth()}</th><th>{m.exec_recovery()}</th><th
									>{m.order_recovery_duration()}</th
								></tr
							></thead
						>
						<tbody>
							{#each data.drawdowns as row, _i (_i)}
								<tr>
									<td>{date(row.peak_ms, $displayTimezone)}</td>
									<td>{date(row.trough_ms, $displayTimezone)}</td>
									<td class="num down">-{fmtNum(row.depth, { digits: 4 })}</td>
									<td>{date(row.recovery_ms, $displayTimezone)}</td>
									<td>{row.recovery_ms ? duration(row.recovery_ms - row.trough_ms) : '-'}</td>
								</tr>
							{/each}
						</tbody>
					</table>
				{:else if data.drawdowns === null}
					<p class="bb-subtle text-xs">
						{data.fx_unavailable?.length
							? m.order_drawdown_fx_unavailable({ currencies: data.fx_unavailable.join(', ') })
							: m.order_drawdown_currency_unavailable()}
					</p>
				{:else}
					<p class="bb-subtle text-xs">-</p>
				{/if}
			</div>
			<div>
				<h3 class="mb-1 text-sm font-semibold">{m.order_holding_distribution()}</h3>
				<dl class="grid grid-cols-[auto_auto] gap-x-4 gap-y-0.5 text-xs tabular-nums">
					{#each data.holding_duration as row, _i (_i)}
						<dt class="bb-muted">
							{row.to_ms
								? `${duration(row.from_ms)} – ${duration(row.to_ms)}`
								: `≥ ${duration(row.from_ms)}`}
						</dt>
						<dd class="text-right">{row.count}</dd>
					{/each}
				</dl>
			</div>
		</div>
	{/if}
</div>
