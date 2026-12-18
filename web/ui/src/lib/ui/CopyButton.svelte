<script lang="ts">
	/**
	 * 复制按钮：成功后图标变为勾 1.2 秒；失败弹出错误 toast。
	 *   <CopyButton text={id} />                       仅图标（ghost，xs）
	 *   <CopyButton text={cmd} label={m.copy()} />     图标 + 文案
	 * text 可以是函数，点击时才求值（大文本不必预先拼接）。
	 */
	import Icon from '$lib/Icon.svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { alerts } from '$lib/stores/alerts';

	interface Props {
		text: string | (() => string);
		/** 按钮文案；省略则只显示图标，aria-label 取「复制」 */
		label?: string;
		size?: 'xs' | 'sm';
		class?: string;
	}
	let { text, label, size = 'xs', class: classes = '' }: Props = $props();
	let done = $state(false);
	let timer: ReturnType<typeof setTimeout> | undefined;

	async function copy(event: MouseEvent) {
		event.stopPropagation();
		const value = typeof text === 'function' ? text() : text;
		try {
			await navigator.clipboard.writeText(value);
			done = true;
			clearTimeout(timer);
			timer = setTimeout(() => (done = false), 1200);
		} catch {
			alerts.error(m.ui_copy_failed());
		}
	}
</script>

<button
	type="button"
	class="btn btn-ghost btn-{size} {label ? '' : 'btn-square'} {classes}"
	aria-label={label ?? m.copy()}
	title={done ? m.copied() : (label ?? m.copy())}
	onclick={copy}
>
	<Icon name={done ? 'check' : 'doc-copy'} class={size === 'xs' ? 'size-3.5' : 'size-4'} />
	{#if label}<span>{done ? m.copied() : label}</span>{/if}
</button>
