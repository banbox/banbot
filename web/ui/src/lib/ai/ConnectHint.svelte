<script lang="ts">
	import { onMount } from 'svelte';
	import Icon from '$lib/Icon.svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { acc } from '$lib/dash/store';
	import { site } from '$lib/stores/site';
	import { aiApi } from './api';
	import {
		dismissHint,
		hasActiveConnection,
		hintDismissed,
		liveMcpOff,
		parseTokens
	} from './connect';

	// 低调的首次使用提示：还没有任何已连接的 AI 时出现，可关闭并记住
	let { live }: { live: boolean } = $props();
	const scope = $derived(live ? `live:${$acc.id}` : `dev:${$site.apiHost}`);
	let visible = $state(false);

	onMount(async () => {
		if (hintDismissed(localStorage, scope) || (live && $acc.role !== 'admin')) return;
		const res = await aiApi(live).tokens();
		if (res.code === 200 && !liveMcpOff(live, res) && !hasActiveConnection(parseTokens(res)))
			visible = true;
	});

	function dismiss() {
		dismissHint(localStorage, scope);
		visible = false;
	}
</script>

{#if visible}
	<div
		class="flex flex-wrap items-center gap-x-3 gap-y-1 rounded-md border border-base-300 bg-base-100 py-1.5 pr-1.5 pl-3 text-[0.8125rem]"
	>
		<Icon name="link" class="size-4 shrink-0 bb-subtle" />
		<span class="min-w-0 flex-1">{m.ai_hint_text()}</span>
		<a
			class="btn btn-ghost btn-xs text-[var(--bb-link)]"
			href={localizeHref(live ? '/dash/ai' : '/ai')}>{m.ai_hint_go()}</a
		>
		<button type="button" class="btn btn-ghost btn-xs" onclick={dismiss}
			>{m.ai_hint_dismiss()}</button
		>
	</div>
{/if}
