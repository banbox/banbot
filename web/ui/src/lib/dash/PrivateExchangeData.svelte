<script lang="ts">
	import type { Snippet } from 'svelte';
	import { derived } from 'svelte/store';
	import * as m from '$lib/paraglide/messages';
	import { getAccApi } from '$lib/netio';
	import { acc } from '$lib/dash/store';
	import { site } from '$lib/stores/site';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { EmptyState, PageHeader, Skeleton } from '$lib/ui';

	let { children, onReady, title }: { children: Snippet; onReady?: () => void; title?: string } =
		$props();
	const apiReady = derived(site, (value) => value.apiReady);
	type Capability = 'loading' | 'error' | 'hub' | 'ready';
	let capability = $state<Capability>('loading');
	let retry = $state(0);

	$effect(() => {
		const { account, token } = $acc;
		const ready = $apiReady;
		void retry;
		capability = 'loading';
		if (!ready || !account || !token || $acc.env === 'dry_run') return;
		let current = true;
		void check();
		function setCapability(next: Capability) {
			if (!current) return;
			capability = next;
			if (next === 'ready') onReady?.();
		}
		async function check() {
			const response = await getAccApi('/private_exchange_data');
			if (!current) return;
			if (response.code === 404) {
				// Older robots expose their Hub mode through the execution status.
				const legacy = await getAccApi('/exec_status');
				setCapability(
					legacy.code === 200 && legacy.mode === 'hub'
						? 'hub'
						: legacy.code === 200 || legacy.code === 404
							? 'ready'
							: 'error'
				);
				return;
			}
			setCapability(
				response.code !== 200
					? 'error'
					: response.hub_credentials_required === true
						? 'hub'
						: 'ready'
			);
		}
		return () => {
			current = false;
		};
	});
</script>

{#snippet gateHead()}
	{#if title}<PageHeader {title} />{/if}
{/snippet}

{#if $acc.env === 'dry_run'}
	<div class="bb-page bb-page-narrow">
		{@render gateHead()}
		<EmptyState
			icon="info"
			title={m.wp15_private_data_dry_run()}
			description={m.pxd_dry_run_desc()}
		>
			<a class="btn btn-sm" href={localizeHref('/dash/board')}>{m.nav_overview()}</a>
		</EmptyState>
	</div>
{:else if capability === 'hub'}
	<div class="bb-page bb-page-narrow">
		{@render gateHead()}
		<EmptyState
			icon="shield"
			title={m.wp15_hub_credentials_title()}
			description={m.wp15_hub_credentials_detail()}
		/>
	</div>
{:else if capability === 'ready'}
	{@render children()}
{:else if capability === 'error'}
	<div class="bb-page bb-page-narrow">
		{@render gateHead()}
		<EmptyState tone="error" icon="alert" title={m.wp15_private_data_unavailable()}>
			<button type="button" class="btn btn-sm" onclick={() => retry++}>
				{m.refresh()}
			</button>
		</EmptyState>
	</div>
{:else if $acc.account}
	<div class="bb-page bb-page-narrow">
		{@render gateHead()}
		<Skeleton lines={4} />
	</div>
{/if}
