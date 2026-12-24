<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { Panel, Disclosure, Tip } from '$lib/ui';
	import { fmtNum, fmtPct } from '$lib/format';
	import { fmtTime } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import type { RunCard, RunCardFigure } from './run-card';

	let { card }: { card: RunCard } = $props();
	const sharpe = $derived(card.robustness.sharpe_interval);
	const fees = $derived(card.assumptions);

	const reasons: Record<string, () => string> = {
		too_few_observations: m.rc_too_few_observations,
		zero_variance: m.rc_zero_variance,
		no_annual_days: m.rc_no_annual_days,
		liquidated: m.rc_liquidated,
		fx_incomplete: m.rc_fx_incomplete,
		no_orders: m.rc_no_orders,
		too_few_symbols: m.rc_too_few_symbols,
		too_few_trades: m.rc_too_few_trades,
		no_profitable_contributor: m.rc_no_profitable_contributor,
		no_source_snapshot: m.rc_no_source_snapshot,
		incomplete_source_snapshot: m.rc_incomplete_source_snapshot
	};
	const reason = (code?: string) => (code ? (reasons[code]?.() ?? code) : '-');

	const figures = $derived<{ label: string; figure: RunCardFigure; note?: string }[]>([
		{ label: m.rc_zero_cost(), figure: card.robustness.zero_cost, note: m.rc_zero_cost_note() },
		...card.robustness.without_top.map((item) => ({
			label:
				item.kind === 'top_symbols'
					? m.rc_without_symbols({ count: item.k })
					: m.rc_without_trades({ count: item.k }),
			figure: item,
			note: item.symbols?.join(', ')
		}))
	]);
	const assumptions = $derived<[string, string][]>([
		[
			m.rc_fees(),
			fmtNum(fees.fee_total) + (fees.fee_rate == null ? '' : ` (${fmtPct(fees.fee_rate, 4)})`)
		],
		[m.rc_slippage(), `${fmtNum(fees.slippage_bps)} bps`],
		[m.rc_latency(), `${fmtNum(fees.order_latency_secs)} s`],
		[
			m.rc_funding(),
			`${fmtNum(fees.funding.net_paid)} · ${fees.funding.modes.join(', ') || '-'} · APR ${fmtNum(fees.funding.apr)}%`
		],
		[m.rc_leverage(), fmtNum(fees.leverage)],
		[m.rc_intrabar(), [fees.intrabar_policy, fees.bt_compat].filter(Boolean).join(' · ') || '-'],
		[
			m.rc_determinism(),
			card.determinism.level === 'strict' ? m.rc_determinism_strict() : m.rc_determinism_ordered()
		],
		[m.rc_warnings(), card.warnings.join(', ') || '-']
	]);
	const identity = $derived<[string, string][]>([
		[m.rc_engine(), `${card.engine.version} · ${card.engine.bt_feature_level}`],
		[
			m.rc_window(),
			`${fmtTime(card.data.start_ms, $displayTimezone)} – ${fmtTime(card.data.end_ms, $displayTimezone)}`
		],
		[m.rc_source_hash(), card.strategy_source.hash ?? reason(card.strategy_source.reason)],
		[m.rc_config_hash(), card.config_hash ?? '-'],
		[m.rc_symbols_hash({ count: card.data.symbol_count }), card.data.symbols_hash ?? '-']
	]);
</script>

<Panel title={m.rc_title()} hint={m.rc_hint()}>
	<div class="flex flex-col gap-3 text-[0.8125rem]">
		<div>
			<div class="bb-subtle text-xs">
				{m.rc_sharpe_interval({ level: sharpe.level * 100 })}<Tip
					text={m.ux3_rc_interval_help({ level: sharpe.level * 100 })}
				/>
			</div>
			{#if sharpe.lower != null && sharpe.upper != null}
				<div class="text-sm font-semibold tabular-nums">
					{fmtNum(sharpe.lower)} – {fmtNum(sharpe.upper)}
				</div>
				{#if sharpe.upper < 0}
					<div class="text-xs text-error">{m.ux3_rc_interval_negative()}</div>
				{:else if sharpe.lower <= 0}
					<div class="text-xs font-medium">{m.ux3_rc_interval_zero()}</div>
				{/if}
				<div class="bb-muted text-xs">
					{m.rc_sharpe_method({
						sharpe: fmtNum(sharpe.sharpe),
						samples: sharpe.samples,
						block: sharpe.block_len ?? 0,
						resamples: sharpe.resamples
					})}
				</div>
			{:else}
				<div class="bb-muted">{reason(sharpe.reason)} (n = {sharpe.samples})</div>
			{/if}
		</div>

		<div class="overflow-x-auto">
			<table class="table table-xs">
				<thead>
					<tr>
						<th>{m.rc_scenario()}<Tip text={m.ux3_rc_scenario_help()} /></th>
						<th class="num">{m.rc_profit()}</th>
						<th class="num">{m.rc_return()}</th>
					</tr>
				</thead>
				<tbody>
					{#each figures as row, index (index)}
						<tr>
							<td>
								{row.label}
								<span class="badge badge-ghost badge-xs">{m.rc_estimate()}</span>
								{#if row.note}<div class="bb-muted break-all">{row.note}</div>{/if}
							</td>
							{#if row.figure.profit == null}
								<td class="bb-muted text-right" colspan="2">{reason(row.figure.reason)}</td>
							{:else}
								<td class="num">{fmtNum(row.figure.profit)}</td>
								<td class="num">{fmtPct(row.figure.profit_pct, 2, { percent: true })}</td>
							{/if}
						</tr>
					{/each}
				</tbody>
			</table>
		</div>

		<Disclosure title={m.rc_assumptions()} variant="plain">
			<dl class="grid gap-x-6 gap-y-2 sm:grid-cols-2">
				{#each [...assumptions, ...identity] as [label, value] (label)}
					<div class="min-w-0">
						<dt class="bb-subtle text-xs">{label}</dt>
						<dd class="break-all tabular-nums">{value}</dd>
					</div>
				{/each}
			</dl>
		</Disclosure>
	</div>
</Panel>
