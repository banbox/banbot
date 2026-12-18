<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { getAccApi, postAccApi } from '$lib/netio';
	import { acc } from '$lib/dash/store';
	import { holdsRole } from '$lib/dash/roles';
	import { Panel } from '$lib/ui';
	import {
		positionModeState,
		refusalReason,
		switchTarget,
		type PositionModeName,
		type PositionModeReason,
		type PositionModeState
	} from '$lib/dash/position-mode';

	let info = $state<PositionModeState | undefined>();
	let loadError = $state('');
	let confirmed = $state(false);
	let busy = $state(false);
	let notice = $state<{ kind: 'ok' | 'error'; text: string } | undefined>();

	const modeName = (mode: string | undefined) =>
		mode === 'hedge'
			? m.pm_mode_hedge()
			: mode === 'oneway'
				? m.pm_mode_oneway()
				: m.pm_mode_unknown();

	const reasonText: Record<PositionModeReason, () => string> = {
		open_positions_or_orders: m.pm_reason_open_positions_or_orders,
		no_permission: m.pm_reason_no_permission,
		unsupported: m.pm_reason_unsupported,
		hub_robot: m.pm_reason_hub_robot,
		invalid_mode: m.pm_reason_invalid_mode,
		mode_unreadable: m.pm_reason_mode_unreadable,
		venue_refused: m.pm_reason_venue_refused
	};
	// a typed refusal shows its localized text, anything else the server's message
	function failureText(rsp: Record<string, unknown>): string {
		const reason = refusalReason(rsp);
		return reason ? reasonText[reason]() : String(rsp.msg ?? rsp.code);
	}

	// only an admin of the account switches; the server refuses everyone else
	const isAdmin = $derived(holdsRole($acc.role));

	let request = 0;
	async function load() {
		const mine = ++request;
		loadError = '';
		const rsp = await getAccApi('/position_mode');
		if (mine !== request) return;
		info = positionModeState(rsp);
		if (!info) loadError = failureText(rsp);
	}

	async function switchTo(mode: PositionModeName) {
		if (!confirmed || busy) return;
		busy = true;
		notice = undefined;
		const rsp = await postAccApi('/position_mode', { mode });
		busy = false;
		confirmed = false;
		const next = positionModeState(rsp);
		if (next) {
			info = next;
			notice = {
				kind: 'ok',
				text: next.changed ? m.pm_switched() : m.pm_unchanged()
			};
		} else {
			notice = {
				kind: 'error',
				text: m.pm_switch_failed({ message: failureText(rsp) })
			};
		}
	}

	// the selected account (re)loads its own info
	$effect(() => {
		void [$acc.url, $acc.account];
		info = undefined;
		notice = undefined;
		confirmed = false;
		void load();
	});

	let target = $derived(info ? switchTarget(info) : undefined);
</script>

<Panel title={m.pm_title()}>
	{#if info}
		{#if !info.issue && !target}
			<!-- normal and not switchable: one compact line -->
			<p class="flex flex-wrap items-center gap-x-2 text-[0.8125rem]" title={m.pm_ok()}>
				<span class="bb-dot-ok" aria-hidden="true"></span>
				<span class="font-medium">{modeName(info.effective ?? info.reported)}</span>
				<span class="bb-muted">{m.pm_policy()} {info.policy}</span>
			</p>
		{:else}
			<dl class="bb-dl">
				<dt>{m.pm_policy()}</dt>
				<dd>{info.policy}</dd>
				<dt>{m.pm_reported()}</dt>
				<dd>{modeName(info.reported)}</dd>
				{#if info.effective}
					<dt>{m.pm_effective()}</dt>
					<dd>{modeName(info.effective)}</dd>
				{/if}
			</dl>
			{#if info.issue}
				<p class="mt-2 text-[0.8125rem] font-medium text-warning" role="alert">
					{m.pm_issue({ message: info.issue.message })}
				</p>
			{:else}
				<p class="mt-2 text-[0.8125rem] bb-muted">{m.pm_ok()}</p>
			{/if}
		{/if}
		{#if target && isAdmin}
			<label class="mt-3 flex items-start gap-2 text-[0.8125rem]">
				<input type="checkbox" class="checkbox checkbox-sm" bind:checked={confirmed} />
				<span>{m.pm_confirm()}</span>
			</label>
			<button
				type="button"
				class="btn btn-sm btn-warning mt-2"
				disabled={!confirmed || busy}
				onclick={() => switchTo(target)}
			>
				{m.pm_switch_to({ mode: modeName(target) })}
			</button>
		{:else if target}
			<p class="mt-2 text-[0.8125rem] bb-muted">{m.pm_read_only()}</p>
		{:else if !info.switchable}
			<p class="mt-2 text-[0.8125rem] bb-muted">{m.pm_not_switchable()}</p>
		{/if}
	{:else if loadError}
		<p class="text-[0.8125rem] text-error" role="alert">
			{m.pm_load_failed({ message: loadError })}
		</p>
	{/if}
	{#if notice}
		<p
			class="mt-2 text-[0.8125rem]"
			class:text-success={notice.kind === 'ok'}
			class:text-error={notice.kind === 'error'}
			role="status"
		>
			{notice.text}
		</p>
	{/if}
</Panel>

<style>
	.bb-dot-ok {
		width: 0.4375rem;
		height: 0.4375rem;
		border-radius: 9999px;
		background: var(--color-success);
	}
</style>
