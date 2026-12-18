<script lang="ts">
	import { page } from '$app/state';
	import * as m from '../../../../lib/paraglide/messages.js';
	import { getLocale, localizeHref } from '$lib/paraglide/runtime';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader } from '$lib/ui';

	let { children } = $props();
	const isAudit = $derived(page.route.id?.endsWith('/audit'));
	const docsHref = $derived(
		isAudit
			? `https://docs.banbot.site/${getLocale()}/guide/bot_usage`
			: `https://docs.banbot.site/${getLocale()}/guide/custom_data#${getLocale() === 'zh-CN' ? '派生序列' : 'derived-series'}`
	);
</script>

<div class="bb-page bb-page-mid min-w-0">
	<PageHeader
		title={m.u4_diagnostics_nav()}
		description={isAudit ? undefined : m.u4_derived_purpose()}
	>
		{#snippet actions()}
			<a
				class="btn btn-sm btn-ghost"
				href={docsHref}
				target="_blank"
				rel="noreferrer"
				title={m.u4_derived_go()}
			>
				<Icon name="book" class="size-4" />{m.u4_diagnostics_cli()}
			</a>
		{/snippet}
		<nav aria-label={m.u4_diagnostics_nav()} class="tabs tabs-border">
			<a
				href={localizeHref('/data/diagnostics')}
				aria-current={!isAudit ? 'page' : undefined}
				class="tab"
				class:tab-active={!isAudit}>{m.u4_derived_title()}</a
			>
			<a
				href={localizeHref('/data/diagnostics/audit')}
				aria-current={isAudit ? 'page' : undefined}
				class="tab"
				class:tab-active={isAudit}>{m.u4_audit_title()}</a
			>
		</nav>
	</PageHeader>
	{@render children()}
</div>
