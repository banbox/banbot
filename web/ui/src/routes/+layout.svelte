<script lang="ts">
	import { alerts } from '$lib/stores/alerts';
	import { page } from '$app/state';
	import Alert from '$lib/Alert.svelte';
	import * as m from '$lib/paraglide/messages.js';
	import Modal from '$lib/kline/Modal.svelte';
	import { modals } from '$lib/stores/modals';
	import { initTimezone } from '$lib/stores/timezone';
	import { site } from '$lib/stores/site';
	import { locales, localizeHref } from '$lib/paraglide/runtime';
	import { initTheme } from '$lib/stores/theme';
	import { keepFocusWhenBusy, keepScrollersFocusable, toastFocus } from '$lib/ui/a11y';
	import { onMount } from 'svelte';
	import '../style.css';

	let { children } = $props();
	onMount(() => {
		const stops = [keepFocusWhenBusy(), keepScrollersFocusable(m.a11y2_scroll_region())];
		return () => stops.forEach((stop) => stop());
	});
	initTimezone();
	initTheme();
</script>

{#if $site.loading}
	<div
		class="fixed inset-0 bg-base-100/40 z-50 flex items-center justify-center"
		role="status"
		aria-live="polite"
	>
		<span class="loading loading-spinner loading-md text-primary"></span>
	</div>
{/if}
<!-- 全局唯一的 toast 区域：纵向堆叠，样式见 style.css 的 .bb-toasts -->
<div
	class="bb-toasts"
	role="region"
	aria-label={m.ui_notifications()}
	aria-live="polite"
	use:toastFocus
>
	{#each $alerts as alert (alert.id)}
		<Alert
			type={alert.type}
			text={alert.text}
			count={alert.count}
			onclose={() => alerts.removeAlert(alert.id)}
			onpause={() => alerts.pause(alert.id)}
			onresume={() => alerts.resume(alert.id)}
		/>
	{/each}
</div>
{#each $modals as modal (modal.id)}
	<Modal
		title={modal.title}
		buttons={modal.buttons}
		show={true}
		center={true}
		click={(tag) => modal.resolve(tag)}
	>
		<!-- modal text holds file names and server messages: it is text, never markup -->
		<p class="whitespace-pre-line wrap-anywhere">{modal.text}</p>
	</Modal>
{/each}
{@render children()}

<!--for Static site generation (SSG)-->
<div style="display:none">
	{#each locales as locale (locale)}
		<a href={localizeHref(page.url.pathname, { locale })}>{locale}</a>
	{/each}
</div>
