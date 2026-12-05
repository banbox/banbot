<script lang="ts">
	import { page } from '$app/state';
	import * as m from '../../../../lib/paraglide/messages.js';
	import { localizeHref } from '$lib/paraglide/runtime';

	let { children } = $props();
	const isAudit = $derived(page.route.id?.endsWith('/audit'));
</script>

<div class="mx-auto w-full min-w-0 max-w-6xl space-y-5 p-4 sm:p-6">
	<a class="link link-primary text-sm" href={localizeHref('/data')}>{m.data()}</a>
	<nav aria-label={m.u4_diagnostics_nav()} class="flex flex-wrap gap-2 border-b border-base-300 pb-3">
		<a
			href={localizeHref('/data/diagnostics')}
			aria-current={!isAudit ? 'page' : undefined}
			class="btn btn-sm"
			class:btn-active={!isAudit}
			class:btn-ghost={isAudit}
		>{m.u4_derived_title()}</a>
		<a
			href={localizeHref('/data/diagnostics/audit')}
			aria-current={isAudit ? 'page' : undefined}
			class="btn btn-sm"
			class:btn-active={isAudit}
			class:btn-ghost={!isAudit}
		>{m.u4_audit_title()}</a>
	</nav>
	{@render children()}
</div>
