<script lang="ts">
	import { untrack } from 'svelte';
	import { site } from '$lib/stores/site';
	import { getApi } from '$lib/netio';
	import { EmptyState } from '$lib/ui';
	import * as m from '$lib/paraglide/messages.js';

	interface Props {
		/** 后端生成页面的接口路径（含查询串），例如 /dev/bt_html?task_id=1&type=assets */
		path: string;
		title: string;
		/** 为 false 时不发请求（例如折叠中的面板） */
		active?: boolean;
		class?: string;
		/** iframe 区域高度（CSS 值），默认随视口自适应 */
		height?: string;
	}
	let {
		path,
		title,
		active = true,
		class: classes = '',
		height = 'clamp(420px, 70vh, 800px)'
	}: Props = $props();

	// 先用请求封装确认接口返回的是 HTML，再渲染 iframe；跨域 iframe 的内容无法读取
	let phase = $state<'idle' | 'checking' | 'ready' | 'failed'>('idle');
	let painted = $state(false);
	let attempt = $state(0);
	const src = $derived(`${$site.apiHost}/api${path}`);

	$effect(() => {
		const target = path;
		void attempt;
		if (!active) return;
		let current = true;
		phase = 'checking';
		painted = false;
		untrack(
			() =>
				void getApi(target).then((result) => {
					if (!current) return;
					const html =
						result.code === 200 &&
						typeof result.data === 'string' &&
						/<\s*(!doctype|html|head|body|div|script|svg)\b/i.test(result.data);
					phase = html ? 'ready' : 'failed';
				})
		);
		return () => {
			current = false;
		};
	});
</script>

<div class="frame {classes}" class:is-failed={phase === 'failed'} style:--frame-h={height}>
	{#if phase === 'failed'}
		<EmptyState
			tone="error"
			icon="alert"
			title={m.bt_frame_failed()}
			description={m.bt_frame_failed_desc()}
		>
			<button class="btn btn-sm" onclick={() => (attempt += 1)}>{m.palette_retry()}</button>
		</EmptyState>
	{:else}
		{#if phase === 'ready'}
			<iframe {src} {title} class="block size-full" onload={() => (painted = true)}></iframe>
		{/if}
		{#if !painted}
			<div class="frame-loading" role="status" aria-label={m.loading()}>
				<div class="skeleton h-4 w-40"></div>
				<div class="skeleton min-h-0 w-full flex-1"></div>
				<div class="flex gap-3">
					<div class="skeleton h-3 w-24"></div>
					<div class="skeleton h-3 w-24"></div>
					<div class="skeleton h-3 w-24"></div>
				</div>
			</div>
		{/if}
	{/if}
</div>

<style>
	.frame {
		position: relative;
		display: flex;
		flex-direction: column;
		justify-content: center;
		height: var(--frame-h);
		background: var(--color-base-100);
	}
	.frame.is-failed {
		height: auto;
		min-height: 15rem;
	}
	.frame-loading {
		position: absolute;
		inset: 0;
		display: flex;
		flex-direction: column;
		gap: 0.75rem;
		padding: 1rem;
		background: var(--color-base-100);
	}
</style>
