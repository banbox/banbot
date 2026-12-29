<script lang="ts">
	import { onMount } from 'svelte';
	import * as m from '$lib/paraglide/messages';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { displayTimezone } from '$lib/stores/timezone';
	import { fmtTime } from '$lib/dateutil';
	import { fmtAmount, toFinite } from '$lib/common';
	import { getRiskSummary, watchDashboard, type RiskSummary } from '$lib/dash/events';
	import { getAccApi } from '$lib/netio';
	import type { LiveGetRiskFreezeOutput } from '$lib/api.gen';
	import RiskFreeze from '$lib/dash/RiskFreeze.svelte';
	import { PageHeader, Panel, EmptyState, Kpi, SideTag, Skeleton } from '$lib/ui';

	let risk = $state<RiskSummary | null>(null);
	let loaded = $state(false);
	let freeze = $state<LiveGetRiskFreezeOutput | null>(null);
	// 404: no execution account is bound, so there is nothing to freeze
	const readFreeze = async () => {
		const r = await getAccApi('/risk_freeze');
		if (r.code === 200) return r as unknown as LiveGetRiskFreezeOutput;
		// a repair running elsewhere holds the account: keep what is shown until it can be read again
		return r.code === 503 ? freeze : null;
	};
	const percent = (value: number | null) =>
		value === null ? '-' : `${fmtAmount(value * 100, 2)}%`;
	// 名义金额未知的持仓排在前面，其余按名义金额倒序
	const positions = $derived(
		risk?.positions
			? [...risk.positions].sort((a, b) => {
					if (a.notional === null || b.notional === null)
						return Number(a.notional !== null) - Number(b.notional !== null);
					return (toFinite(b.notional) ?? 0) - (toFinite(a.notional) ?? 0);
				})
			: null
	);
	const totalNotional = $derived(
		positions?.reduce((sum, position) => sum + (toFinite(position.notional) ?? 0), 0) ?? 0
	);
	const ddTone = (value: number | null) => (value !== null && value > 0 ? 'danger' : 'neutral');
	const unknownPositions = $derived(
		positions?.filter((position) => position.notional === null).length ?? 0
	);

	onMount(() =>
		watchDashboard(['balance'], async (_, isCurrent) => {
			if (!isCurrent()) return;
			const [next, frozen] = await Promise.all([getRiskSummary(), readFreeze()]);
			if (isCurrent()) {
				freeze = frozen;
				risk = next;
				loaded = true;
			}
		})
	);
</script>

<div class="bb-page">
	<PageHeader title={m.exec_risk_title()}>
		{#snippet meta()}
			{#if risk}
				<span
					class="badge badge-soft badge-sm {risk.entry_enabled === null
						? ''
						: risk.entry_enabled
							? 'badge-success'
							: 'badge-warning'}"
				>
					{risk.entry_enabled === null
						? m.live_unknown()
						: risk.entry_enabled
							? m.allow_entry()
							: m.exec_entry_paused()}
				</span>
			{/if}
		{/snippet}
		{#snippet actions()}
			<a class="btn btn-sm btn-ghost" href={localizeHref('/dash/exec')}>{m.exec_title()}</a>
			<a class="btn btn-sm btn-ghost" href={localizeHref('/dash/approvals')}
				>{m.approvals_title()}</a
			>
			<a class="btn btn-sm btn-ghost" href={localizeHref('/dash/audit')}>{m.live_audit()}</a>
		{/snippet}
	</PageHeader>

	{#if risk?.exit_alerts?.length}
		<div class="alert alert-soft alert-error flex-col items-start gap-1" role="alert">
			<strong class="text-sm">{m.mm_alert_exit_lost()}</strong>
			{#each risk.exit_alerts.toReversed() as exit (exit.order_id + exit.at_ms)}
				<span class="text-[0.8125rem] wrap-anywhere"
					>{m.mm_alert_exit_lost_hint({
						detail: `${exit.instrument} (${exit.strategy}) · ${exit.code}`
					})}
					<span class="bb-subtle">{fmtTime(exit.at_ms, $displayTimezone, true)}</span></span
				>
			{/each}
		</div>
	{/if}

	{#if freeze}
		<RiskFreeze {freeze} onchange={async () => (freeze = await readFreeze())} />
	{/if}

	{#if risk}
		<div class="bb-kpis">
			<Kpi compact label={m.entry_status()}>
				<span class:text-warning={risk.entry_enabled === false}>
					{risk.entry_enabled === null
						? m.live_unknown()
						: risk.entry_enabled
							? m.allow_entry()
							: m.exec_entry_paused()}
				</span>
				{#if risk.entry_until_ms > Date.now()}
					<!-- 恢复时间整体不折行；格子过窄时只在说明与时间之间换行 -->
					<span class="block text-xs font-normal bb-muted">
						{m.exec_entry_until()}
						<time class="whitespace-nowrap" title={fmtTime(risk.entry_until_ms, $displayTimezone)}
							>{fmtTime(risk.entry_until_ms, $displayTimezone, true)}</time
						>
					</span>
				{/if}
			</Kpi>
			<Kpi
				label={m.exec_gross_exposure()}
				value={fmtAmount(risk.gross_exposure)}
				sub={risk.gross_exposure === null ? undefined : risk.currency}
			/>
			<Kpi
				label={m.exec_margin_used()}
				value={fmtAmount(risk.margin_used)}
				sub={risk.margin_used === null ? undefined : risk.currency}
			/>
			<Kpi
				label={m.exec_daily_drawdown()}
				value={percent(risk.daily_drawdown)}
				tone={ddTone(risk.daily_drawdown)}
				hint={m.exec_drawdown_hint()}
			/>
			<Kpi
				label={m.exec_account_drawdown()}
				value={percent(risk.account_drawdown)}
				tone={ddTone(risk.account_drawdown)}
				hint={m.exec_drawdown_hint()}
			/>
		</div>

		<Panel title={m.exec_exposure_by_instrument()} count={positions?.length} flush>
			{#snippet actions()}
				{#if unknownPositions}
					<span class="badge badge-soft badge-warning badge-sm"
						>{m.exec_unknown_notional_count({ count: unknownPositions })}</span
					>
				{/if}
			{/snippet}
			{#if positions?.length}
				<div class="bb-scroll-x max-h-[70vh] overflow-auto">
					<table class="table table-sm table-pin-rows">
						<thead
							><tr
								><th>{m.exec_instrument()}</th><th>{m.direction()}</th><th class="num"
									>{m.exec_notional()} ({risk.currency})</th
								><th class="w-48">{m.exec_exposure_share()}</th></tr
							></thead
						>
						<tbody>
							{#each positions as position (position.instrument + ':' + position.direction)}
								<tr>
									<td class="whitespace-nowrap">{position.instrument}</td>
									<td><SideTag compact side={position.direction} /></td>
									<td class="num">
										{#if position.notional === null}
											<span class="badge badge-soft badge-warning badge-sm">{m.live_unknown()}</span
											>
										{:else}{fmtAmount(position.notional)}{/if}
									</td>
									<td>
										{#if position.notional !== null && totalNotional > 0}
											<div class="flex items-center gap-2">
												<progress
													class="progress progress-primary w-24"
													value={toFinite(position.notional) ?? 0}
													max={totalNotional}
												></progress>
												<span class="bb-muted text-xs tabular-nums"
													>{percent((toFinite(position.notional) ?? 0) / totalNotional)}</span
												>
											</div>
										{:else}<span class="bb-muted">-</span>{/if}
									</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
			{:else if positions}
				<EmptyState title={m.exec_empty()} description={m.dash_risk_positions_empty()} />
			{:else}
				<EmptyState title={m.exec_unavailable()} description={m.dash_status_unavailable_hint()} />
			{/if}
		</Panel>
	{:else if loaded}
		<EmptyState
			tone="error"
			title={m.exec_unavailable()}
			description={m.dash_status_unavailable_hint()}
		/>
	{:else}
		<Skeleton variant="kpis" count={5} />
	{/if}
</div>
