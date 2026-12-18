<script lang="ts">
	/**
	 * 内联提示条：统一字号（text-label）、内边距、图标。
	 *   <Notice tone="warn">保存会覆盖线上配置</Notice>
	 *   <Notice tone="error" title={m.xxx()} compact>{msg}</Notice>
	 *   <Notice dismissible storageKey="dev-home-intro">一次性说明</Notice>   关闭后记住，不再出现
	 *   <Notice tone="info">…{#snippet actions()}<button class="btn btn-xs">…</button>{/snippet}</Notice>
	 * error/warn 用 role=alert，其余 role=status。icon 传 false 不显示图标。
	 */
	import { onMount, type Snippet } from 'svelte';
	import Icon from '$lib/Icon.svelte';
	import * as m from '$lib/paraglide/messages.js';

	interface Props {
		tone?: 'info' | 'ok' | 'warn' | 'error';
		title?: string;
		compact?: boolean;
		dismissible?: boolean;
		/** 配合 dismissible：记住「已关闭」的 localStorage 键（自动加前缀 bb-notice:） */
		storageKey?: string;
		icon?: string | false;
		class?: string;
		actions?: Snippet;
		children: Snippet;
	}
	let {
		tone = 'info',
		title,
		compact = false,
		dismissible = false,
		storageKey,
		icon,
		class: classes = '',
		actions,
		children
	}: Props = $props();

	const iconName = $derived(
		icon === false
			? ''
			: (icon ?? { info: 'info', ok: 'check-circle', warn: 'alert', error: 'alert' }[tone])
	);
	let hidden = $state(false);
	const key = $derived(storageKey ? `bb-notice:${storageKey}` : '');
	onMount(() => {
		if (!key) return;
		try {
			if (localStorage.getItem(key) === '1') hidden = true;
		} catch {
			/* 忽略 */
		}
	});
	function dismiss() {
		hidden = true;
		if (!key) return;
		try {
			localStorage.setItem(key, '1');
		} catch {
			/* 忽略 */
		}
	}
</script>

{#if !hidden}
	<div
		class="bb-alert is-{tone} {classes}"
		class:bb-alert-compact={compact}
		role={tone === 'error' || tone === 'warn' ? 'alert' : 'status'}
	>
		{#if iconName}<Icon name={iconName} class="bb-alert-icon size-4" />{/if}
		<div class="bb-alert-body">
			{#if title}<div class="bb-alert-title">{title}</div>{/if}
			{@render children()}
		</div>
		{#if actions || dismissible}
			<div class="bb-alert-actions">
				{#if actions}{@render actions()}{/if}
				{#if dismissible}
					<button
						type="button"
						class="btn btn-ghost btn-xs btn-square"
						aria-label={m.ui_dismiss_notice()}
						onclick={dismiss}
					>
						<Icon name="x" class="size-3.5" />
					</button>
				{/if}
			</div>
		{/if}
	</div>
{/if}

<style>
	.bb-alert-compact {
		padding-block: 0.25rem;
	}
</style>
