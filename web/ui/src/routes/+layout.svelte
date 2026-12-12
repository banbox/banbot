<script lang="ts">
	import { alerts } from '$lib/stores/alerts';
	import { page } from '$app/state';
	import Alert from '$lib/Alert.svelte';
	import Modal from '$lib/kline/Modal.svelte';
	import { modals } from '$lib/stores/modals';
	import { initTimezone } from '$lib/stores/timezone';
	import { site } from '$lib/stores/site';
	import { locales, localizeHref } from '$lib/paraglide/runtime';
	import { initTheme } from '$lib/stores/theme';
	import '../style.css';

	let { children } = $props();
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
<!-- 添加alerts显示区域 -->
<div class="alerts-container z-[1000]">
	{#each $alerts as alert (alert.id)}
		<Alert type={alert.type} text={alert.text} />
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
		<!-- eslint-disable-next-line svelte/no-at-html-tags -- modal text is app-supplied markup, rendered as-is by design -->
		{@html modal.text}
	</Modal>
{/each}
{@render children()}

<!--for Static site generation (SSG)-->
<div style="display:none">
	{#each locales as locale (locale)}
		<a href={localizeHref(page.url.pathname, { locale })}>{locale}</a>
	{/each}
</div>

<style>
	.alerts-container {
		position: fixed;
		top: 0;
		left: 0;
		right: 0;
		pointer-events: none; /* 允许点击alerts下面的元素 */
	}
</style>
