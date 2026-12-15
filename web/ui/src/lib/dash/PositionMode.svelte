<script lang="ts">
	import { onMount } from 'svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { getAccApi, postAccApi } from '$lib/netio';
	import { acc } from '$lib/dash/store';
	import { Panel } from '$lib/ui';
	import {
		positionModeState,
		switchTarget,
		type PositionModeName,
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

	async function load() {
		loadError = '';
		const rsp = await getAccApi('/position_mode');
		info = positionModeState(rsp);
		if (!info) loadError = String(rsp.msg ?? rsp.code);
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
				text: m.pm_switch_failed({ message: String(rsp.msg ?? rsp.code) })
			};
		}
	}

	onMount(load);
	// another account selected: read its info
	$effect(() => {
		void [$acc.url, $acc.account];
		load();
	});

	let target = $derived(info ? switchTarget(info) : undefined);
</script>

<Panel title={m.pm_title()}>
	{#if info}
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
			<p class="mt-2 text-sm font-medium text-warning" role="alert">
				{m.pm_issue({ message: info.issue.message })}
			</p>
		{:else}
			<p class="mt-2 text-sm bb-muted">{m.pm_ok()}</p>
		{/if}
		{#if target}
			<label class="mt-3 flex items-start gap-2 text-sm">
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
		{:else if !info.switchable}
			<p class="mt-2 text-sm bb-muted">{m.pm_not_switchable()}</p>
		{/if}
	{:else if loadError}
		<p class="text-sm text-error" role="alert">{m.pm_load_failed({ message: loadError })}</p>
	{/if}
	{#if notice}
		<p
			class="mt-2 text-sm"
			class:text-success={notice.kind === 'ok'}
			class:text-error={notice.kind === 'error'}
			role="status"
		>
			{notice.text}
		</p>
	{/if}
</Panel>
