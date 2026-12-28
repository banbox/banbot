<script lang="ts">
	import { onMount } from 'svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { PageHeader, EmptyState, Skeleton, Panel, CopyButton } from '$lib/ui';
	import { acc } from '$lib/dash/store';
	import { holdsRole } from '$lib/dash/roles';
	import StatusStrip from '$lib/advice/StatusStrip.svelte';
	import ProposalPanel from '$lib/advice/ProposalPanel.svelte';
	import Stream from '$lib/advice/Stream.svelte';
	import Scores from '$lib/advice/Scores.svelte';
	import Refused from '$lib/advice/Refused.svelte';
	import PushForm from '$lib/advice/PushForm.svelte';
	import { downloadExport, getStatus } from '$lib/advice/api';
	import { ENABLE_SNIPPET, type AdviceStatus } from '$lib/advice/logic';
	import { getLocale } from '$lib/paraglide/runtime';
	import ReasonCodes from '$lib/advice/ReasonCodes.svelte';
	const guide = $derived(`https://docs.banbot.site/${getLocale()}/guide/ai_advice.html`);

	let status = $state.raw<AdviceStatus>();
	let unsupported = $state(false);
	let error = $state('');
	let now = $state(Date.now());
	let refreshKey = $state(0);
	let exporting = $state(false);
	let exportError = $state('');
	let request = 0;
	let focus = $state.raw<{ id: string }>();

	async function loadStatus() {
		const current = ++request;
		const rsp = await getStatus();
		if (current !== request) return;
		unsupported = rsp.code === 404;
		error = rsp.code === 200 || unsupported ? '' : rsp.msg || m.advice_load_failed();
		if (rsp.code === 200) status = rsp as unknown as AdviceStatus;
	}
	function refresh() {
		refreshKey += 1;
		void loadStatus();
	}
	onMount(() => {
		void loadStatus();
		const tick = window.setInterval(() => (now = Date.now()), 5000);
		const poll = window.setInterval(loadStatus, 30_000);
		return () => {
			window.clearInterval(tick);
			window.clearInterval(poll);
		};
	});

	async function exportRecords() {
		exporting = true;
		exportError = await downloadExport(m.advice_load_failed());
		exporting = false;
	}
	const canPush = $derived(
		status?.enabled &&
			(status.mode === 'shadow' || status.mode === 'paper') &&
			status.posture_source === 'push' &&
			holdsRole($acc.role, 'admin')
	);
</script>

<svelte:head><title>{m.advice_title()}</title></svelte:head>

<div class="bb-page">
	<PageHeader title={m.advice_title()} description={m.advice_desc()}>
		{#snippet actions()}
			<button type="button" class="btn btn-sm" onclick={refresh}>{m.advice_refresh()}</button>
			{#if status?.enabled && !status.failed}
				<button type="button" class="btn btn-sm" disabled={exporting} onclick={exportRecords}
					>{m.advice_export()}</button
				>
			{/if}
		{/snippet}
	</PageHeader>

	{#if unsupported}
		<EmptyState
			icon="info"
			title={m.advice_unsupported()}
			description={m.ux7_advice_unsupported_hint()}
		>
			<a class="btn btn-sm" href={guide} target="_blank" rel="noreferrer">{m.ux7_advice_guide()}</a>
		</EmptyState>
	{:else if error}
		<EmptyState tone="error" title={error} onretry={loadStatus} />
	{:else if !status}
		<Skeleton lines={5} />
	{:else if !status.enabled}
		<EmptyState icon="academic" title={m.advice_disabled()} description={m.advice_disabled_hint()}>
			<a class="btn btn-sm" href={guide} target="_blank" rel="noreferrer">{m.ux7_advice_guide()}</a>
		</EmptyState>
		<Panel title={m.advice_snippet()}>
			{#snippet actions()}<CopyButton text={ENABLE_SNIPPET} />{/snippet}
			<pre class="overflow-x-auto text-xs">{ENABLE_SNIPPET}</pre>
		</Panel>
	{:else}
		{#if exportError}<p role="alert" class="text-error text-sm">{exportError}</p>{/if}
		<StatusStrip {status} {now} />
		{#if !status.failed}
			<Refused {status} show={(id) => (focus = { id })} />
			<Stream {refreshKey} {focus} />
			<ProposalPanel {status} />
			<Scores {refreshKey} {status} />
			{#if canPush}<PushForm {status} pushed={refresh} />{/if}
			<ReasonCodes />
			<p class="bb-muted text-xs">{m.advice_export_note()}</p>
		{/if}
	{/if}
</div>
