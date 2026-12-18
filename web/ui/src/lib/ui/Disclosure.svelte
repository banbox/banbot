<script lang="ts">
	/**
	 * 折叠区（原生 <details>）：统一 summary 高度、自绘箭头、可记忆展开状态。
	 *   <Disclosure title={m.raw_json()}>…</Disclosure>
	 *   <Disclosure title="参数" bind:open badge={n} storageKey="bt-new-params" variant="panel">…</Disclosure>
	 * 约定：风险、状态、关键 KPI 不放进 Disclosure、不默认折叠；JSON/原始数据/方法说明/长日志才折叠。
	 * variant：plain 无边框；section 上下 hairline；panel 与 Panel 同款边框，summary 作为面板头。
	 */
	import { onMount, type Snippet } from 'svelte';
	import Tip from './Tip.svelte';

	interface Props {
		title: string;
		open?: boolean;
		hint?: string;
		badge?: string | number;
		/** 记忆展开状态的 localStorage 键（自动加前缀 bb-disc:） */
		storageKey?: string;
		variant?: 'plain' | 'section' | 'panel';
		class?: string;
		/** summary 右侧的操作（点击不会触发折叠） */
		actions?: Snippet;
		children: Snippet;
	}
	let {
		title,
		open = $bindable(false),
		hint,
		badge,
		storageKey,
		variant = 'plain',
		class: classes = '',
		actions,
		children
	}: Props = $props();

	const key = $derived(storageKey ? `bb-disc:${storageKey}` : '');
	onMount(() => {
		if (!key) return;
		try {
			const saved = localStorage.getItem(key);
			if (saved === '1') open = true;
			else if (saved === '0') open = false;
		} catch {
			/* 隐私模式下忽略 */
		}
	});
	function toggled() {
		if (!key) return;
		try {
			localStorage.setItem(key, open ? '1' : '0');
		} catch {
			/* 忽略 */
		}
	}
</script>

<details
	class="bb-disc {variant === 'panel' ? 'bb-panel' : ''} {variant === 'section'
		? 'bb-disc-section'
		: ''} {classes}"
	bind:open
	ontoggle={toggled}
>
	<summary class={variant === 'panel' ? 'bb-panel-head bb-disc-head' : 'bb-disc-head'}>
		<span class="bb-disc-title">{title}</span>
		{#if badge !== undefined && badge !== ''}<span class="badge badge-ghost badge-sm num"
				>{badge}</span
			>{/if}
		{#if hint}<Tip text={hint} />{/if}
		{#if actions}
			<!-- svelte-ignore a11y_no_static_element_interactions, a11y_click_events_have_key_events -->
			<span class="bb-disc-actions" onclick={(e) => e.preventDefault()}>{@render actions()}</span>
		{/if}
	</summary>
	<div class={variant === 'panel' ? 'bb-panel-body' : 'bb-disc-body'}>{@render children()}</div>
</details>

<style>
	.bb-disc-title {
		min-width: 0;
		overflow: hidden;
		text-overflow: ellipsis;
		white-space: nowrap;
	}
	.bb-disc-actions {
		margin-left: auto;
		display: inline-flex;
		align-items: center;
		gap: 0.375rem;
	}
	.bb-disc-body {
		padding-block: 0.5rem 0.25rem;
	}
	.bb-disc-section > .bb-disc-head {
		padding-inline: 0.25rem;
	}
	.bb-disc-section > .bb-disc-body {
		padding-inline: 0.25rem;
		padding-bottom: 0.75rem;
	}
	.bb-disc:not([open]).bb-panel > .bb-panel-head {
		border-bottom-color: transparent;
	}
	.bb-disc.bb-panel > summary {
		color: var(--color-base-content);
	}
</style>
