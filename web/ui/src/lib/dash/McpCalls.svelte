<script lang="ts">
	import { untrack } from 'svelte';
	import * as m from '$lib/paraglide/messages';
	import { displayTimezone } from '$lib/stores/timezone';
	import { fmtTime } from '$lib/dateutil';
	import { mcpCalls, type McpCall } from '$lib/dash/ops';
	import { acc } from '$lib/dash/store';
	import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
	import { diagnosticFailure } from '$lib/dash/diagnostics';
	import { localizeHref } from '$lib/paraglide/runtime';
	import Icon from '$lib/Icon.svelte';
	import { Panel, EmptyState } from '$lib/ui';

	const outcomeLabels: Record<string, () => string> = {
		ok: m.ux11_outcome_ok,
		forbidden: m.ux11_outcome_forbidden,
		unauthorized: m.ux11_outcome_unauthorized,
		rate_limited: m.ux11_outcome_rate_limited,
		not_found: m.ux11_outcome_not_found,
		invalid_argument: m.ux11_outcome_invalid,
		conflict: m.ux11_outcome_conflict,
		in_progress: m.ux11_outcome_in_progress,
		unavailable: m.ux11_outcome_unavailable,
		internal: m.ux11_outcome_internal
	};
	const refusals = ['forbidden', 'unauthorized', 'rate_limited'];
	const levelLabels: Record<string, () => string> = {
		read: m.ux11_level_read,
		operate: m.ux11_level_operate,
		trade: m.ux11_level_trade
	};
	const outcomeLabel = (v: string) => outcomeLabels[v]?.() ?? v;
	const levelLabel = (v: string) => (v ? (levelLabels[v]?.() ?? v) : '-');
	const outcomeTone = (v: string) =>
		v === 'ok' ? 'badge-success' : refusals.includes(v) ? 'badge-warning' : 'badge-error';

	// hours back from the last load
	let range = $state(1);
	let span = { from_ms: 0, to_ms: 0 };
	let cursor = $state('');
	let calls = $state.raw<McpCall[]>([]);
	let info = $state<{ enabled: boolean; retention_days: number; dropped: number }>();
	let loading = $state(true);
	let error = $state<ReturnType<typeof diagnosticFailure>>();
	let request = 0;

	export async function load(more = false) {
		loading = true;
		error = undefined;
		const account = $acc;
		const version = ++request;
		if (!more) {
			// a fixed end keeps the pages apart while new calls arrive
			const now = Date.now();
			span = { from_ms: now - range * 3_600_000, to_ms: now + 1 };
		}
		const rsp = await mcpCalls({ ...span, limit: 100, ...(more ? { cursor } : {}) });
		if (account !== $acc || version !== request) return;
		const ok = rsp.code === 200;
		const got: McpCall[] = ok && Array.isArray(rsp.calls) ? rsp.calls : [];
		calls = more ? [...calls, ...got] : got;
		cursor = ok ? (rsp.next_cursor ?? '') : '';
		info = ok
			? { enabled: rsp.enabled, retention_days: rsp.retention_days, dropped: rsp.dropped }
			: undefined;
		if (!ok) error = diagnosticFailure(rsp.code, rsp.msg);
		loading = false;
	}

	$effect(() => {
		if (!$acc.token) return;
		untrack(() => {
			void load();
		});
		return () => {
			request++;
		};
	});
</script>

{#snippet outcome(call: McpCall)}
	<span
		class="badge badge-soft badge-sm h-auto {outcomeTone(call.outcome)}"
		title={call.outcome}
		data-outcome={call.outcome}>{outcomeLabel(call.outcome)}</span
	>
	{#if call.error}
		<bdi class="mt-0.5 block text-xs bb-muted wrap-anywhere" dir="auto">{call.error}</bdi>
	{/if}
{/snippet}

<form class="bb-toolbar" onsubmit={(event) => event.preventDefault()}>
	<label class="flex items-center gap-1.5 text-xs">
		<span class="bb-muted">{m.ux7_audit_range()}</span>
		<select
			class="select select-sm w-36"
			value={String(range)}
			onchange={(event) => {
				range = Number(event.currentTarget.value);
				load();
			}}
		>
			<option value="1">{m.ux7_audit_hour()}</option>
			<option value="24">{m.ux7_audit_day()}</option>
			<option value="168">{m.ux11_last_week()}</option>
		</select>
	</label>
	<button type="button" class="btn btn-sm" onclick={() => load()} disabled={loading || !$acc.token}>
		<Icon name="refresh" class="size-4" />
		{m.refresh()}
	</button>
	{#if info?.dropped}
		<span class="badge badge-soft badge-warning badge-sm h-auto" role="status"
			>{m.ux11_dropped({ count: info.dropped })}</span
		>
	{/if}
</form>

<Panel title={m.ux11_calls_tab()} count={$acc.token && !error ? calls.length : undefined} flush>
	{#snippet actions()}
		<span class="bb-subtle text-xs">{$displayTimezone}</span>
	{/snippet}
	{#if info?.enabled}
		<p class="border-b border-base-300 px-4 py-2 text-xs bb-muted">
			{m.ux11_calls_note({ days: info.retention_days })}
		</p>
	{/if}
	{#if !$acc.token}
		<EmptyState icon="clipboard-check" title={m.u6_hub_no_account()}>
			<a class="btn btn-sm" href={localizeHref('/dash')}>{m.bot_list()}</a>
		</EmptyState>
	{:else if error === 'permission'}
		<EmptyState icon="clipboard-check" title={m.ux11_admin_only()} />
	{:else if error}
		<div class="p-4"><DiagnosticError state={error} /></div>
	{:else if loading && !calls.length}
		<p class="flex items-center gap-2 p-4 text-[0.8125rem] bb-muted" role="status">
			<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.ux11_loading()}
		</p>
	{:else if info && !info.enabled}
		<EmptyState icon="clipboard-check" title={m.ux11_off()} description={m.ux11_off_desc()} />
	{:else if !calls.length}
		<EmptyState icon="clipboard-check" title={m.no_data()} description={m.ux11_empty_desc()} />
	{:else}
		<div
			class="transition-opacity {loading ? 'pointer-events-none opacity-60' : ''}"
			aria-busy={loading}
		>
			<div class="bb-scroll-x hidden overflow-auto md:block">
				<table class="table table-sm table-pin-rows">
					<thead>
						<tr>
							<th title={$displayTimezone}>{m.time()}</th>
							<th>{m.ux11_tool()}</th>
							<th>{m.ux11_client()}</th>
							<th>{m.ux11_level()}</th>
							<th>{m.ux7_audit_outcome()}</th>
							<th class="text-right">{m.ux11_duration()}</th>
						</tr>
					</thead>
					<tbody>
						{#each calls as call (call)}
							<tr class={call.outcome === 'ok' ? '' : 'bg-base-200'}>
								<td class="whitespace-nowrap">{fmtTime(call.at_ms, $displayTimezone)}</td>
								<td class="font-mono text-xs wrap-anywhere">{call.tool}</td>
								<td class="max-w-48 wrap-anywhere" title={call.key_id}
									><bdi dir="auto">{call.client || '-'}</bdi></td
								>
								<td class="whitespace-nowrap">{levelLabel(call.level)}</td>
								<td class="max-w-[24rem]">{@render outcome(call)}</td>
								<td class="whitespace-nowrap text-right">{call.duration_ms} ms</td>
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
			<ul class="divide-y divide-base-300 md:hidden">
				{#each calls as call (call)}
					<li class="px-4 py-2 {call.outcome === 'ok' ? '' : 'bg-base-200'}">
						<div class="flex flex-wrap items-baseline justify-between gap-x-2">
							<span class="min-w-0 font-mono text-xs font-medium wrap-anywhere">{call.tool}</span>
							<span class="text-xs bb-muted">{fmtTime(call.at_ms, $displayTimezone)}</span>
						</div>
						<div class="mb-1 text-xs bb-muted wrap-anywhere">
							<bdi dir="auto">{call.client || '-'}</bdi> · {levelLabel(call.level)} · {call.duration_ms}
							ms
						</div>
						{@render outcome(call)}
					</li>
				{/each}
			</ul>
		</div>
	{/if}
	{#if cursor && !error}
		<div class="border-t border-base-300 p-2 text-center">
			<button type="button" class="btn btn-sm" disabled={loading} onclick={() => load(true)}
				>{m.ux8_audit_range_more()}</button
			>
		</div>
	{/if}
</Panel>
